package jp.rumi_room.rntp_java;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.DatagramChannel;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import jp.rumi_room.rntp_java.Type.RNTPMessage;

public class RNTP {
	//受信コールバック
	public interface MessageListener {
		void on_message(RNTPMessage message);
	}

	//送信コールバック
	public interface SendListener {
		void on_send_success(long message_id);
		void on_send_failure(long message_id);
	}

	private final int PORT;
	private DatagramChannel channel;
	private Selector selector;

	private Thread loop_worker;
	private volatile boolean loop_worker_enable = true;
	private volatile boolean stopping; //停止処理中（待機中送信の開始と新規送信を止める）
	private final Object lifecycle_lock = new Object(); //start/stopと送信受付の直列化
	private boolean shutdown_hook_registered;

	private MessageListener message_listener;
	private SendListener send_listener;

	//統計（診断用）
	private long stat_sent_packets;
	private long stat_received_packets;
	private long stat_resend_rounds;
	private long stat_decodes;
	private long stat_loop_iterations;
	private boolean pacing_remains; //ペーシング待ちが残っている（次のループで即座に続ける）
	private long stat_congestion_shrinks;

	public long get_stat_sent_packets() {
		return stat_sent_packets;
	}

	public long get_stat_received_packets() {
		return stat_received_packets;
	}

	public long get_stat_resend_rounds() {
		return stat_resend_rounds;
	}

	public long get_stat_decodes() {
		return stat_decodes;
	}

	public long get_stat_loop_iterations() {
		return stat_loop_iterations;
	}

	public long get_stat_congestion_shrinks() {
		return stat_congestion_shrinks;
	}

	//輻輳制御の現在のパケット窓（10msあたり。宛先が複数なら最大値、無ければ0）
	public int get_stat_packet_window() {
		int max_window = 0;
		for (CongestionState congestion : congestion_map.values()) {
			if (congestion.packet_window > max_window) max_window = congestion.packet_window;
		}
		return max_window;
	}

	//設定
	private int default_k = 10;
	private int default_m = 3;
	private long max_message_size = 16L * 1024 * 1024;
	private int max_inflight_per_source = 64;
	private boolean congestion_control_enable = false;

	//タイマー（ミリ秒、RCK-4第7.1節）
	private long retransmit_ms = 5000;
	private long reorder_grace_ms = 100;
	private long end_loss_ms = 2000;
	private long resend_request_ms = 2000;
	private long no_progress_discard_ms = 30000;
	private long no_communication_discard_ms = 60000;
	private long completed_retention_ms = 120000;
	//無進展時の欠け報告（スタール）の間隔（RCK-4 1.1.0第6章項目5。0で無効）
	private long stall_resend_request_ms = 1000;
	private long total_timeout_ms = 60000;
	private int max_no_response_count = 5;
	private int max_round_count = 10;
	private long resend_coalesce_ms = 20;
	//ペーシング（輻輳制御ON時）: 1ms刻みでパケット窓の1/10ずつ送る
	private long pacing_interval_ms = 1;

	private final SecureRandom random = new SecureRandom();

	//利用側スレッドからの送信要求キュー
	private final ConcurrentLinkedQueue<SendRequest> send_request_queue = new ConcurrentLinkedQueue<SendRequest>();

	//送信中・受信中・完了保持の状態（イベントループスレッドだけが触る）
	private final HashMap<Long, SenderState> sender_map = new HashMap<Long, SenderState>();
	private final HashMap<SocketAddress, HashMap<Long, ReceiverState>> receiver_map = new HashMap<SocketAddress, HashMap<Long, ReceiverState>>();
	private final HashMap<SocketAddress, HashMap<Long, Long>> completed_map = new HashMap<SocketAddress, HashMap<Long, Long>>();
	private final HashMap<SocketAddress, AdaptiveState> adaptive_map = new HashMap<SocketAddress, AdaptiveState>();
	private final HashMap<SocketAddress, CongestionState> congestion_map = new HashMap<SocketAddress, CongestionState>();

	//返信待ち（send_and_wait）
	private final HashMap<Long, Waiter> waiter_map = new HashMap<Long, Waiter>();

	//送信要求
	private static class SendRequest {
		final long message_id;
		final InetSocketAddress dest;
		final byte[] data;
		final long reply_to_id;

		SendRequest(long message_id, InetSocketAddress dest, byte[] data, long reply_to_id) {
			this.message_id = message_id;
			this.dest = dest;
			this.data = data;
			this.reply_to_id = reply_to_id;
		}
	}

	//返信待ち
	private static class Waiter {
		final CountDownLatch latch = new CountDownLatch(1);
		RNTPMessage reply_message;
		boolean failed;
	}

	//適応mの状態（宛先ごと）
	private static class AdaptiveState {
		int current_m;
		int clean_streak;

		AdaptiveState(int default_m) {
			this.current_m = default_m;
		}
	}

	//輻輳制御の状態（宛先ごと）
	private static class CongestionState {
		int inflight_limit = 8; //同時送信メッセージ数の上限
		int packet_window = 700; //10msあたりに送ってよいパケット数
		long next_pacing_nano; //次にパケットを送ってよい時刻
		long last_shrink_nano; //最後に窓を狭めた時刻
		long cumulative_delivered; //届いたパケットの累計（レート計測用）
		java.util.ArrayDeque<long[]> rate_history = new java.util.ArrayDeque<long[]>(); //{時刻, 累計}の履歴
		long last_pacing_nano; //最後にトークンを補充した時刻
		double pacing_tokens; //トークンバケット
	}

	//受信状態の取得（送信元 -> ID の2段マップ）
	private ReceiverState get_receiver(SocketAddress from, long message_id) {
		HashMap<Long, ReceiverState> per_source_map = receiver_map.get(from);
		if (per_source_map == null) return null;
		return per_source_map.get(message_id);
	}

	private void put_receiver(ReceiverState state) {
		HashMap<Long, ReceiverState> per_source_map = receiver_map.get(state.from);
		if (per_source_map == null) {
			per_source_map = new HashMap<Long, ReceiverState>();
			receiver_map.put(state.from, per_source_map);
		}
		per_source_map.put(state.message_id, state);
	}

	private void remove_receiver(SocketAddress from, long message_id) {
		HashMap<Long, ReceiverState> per_source_map = receiver_map.get(from);
		if (per_source_map == null) return;
		per_source_map.remove(message_id);
		if (per_source_map.isEmpty()) {
			receiver_map.remove(from);
		}
	}

	private int count_receiver(SocketAddress from) {
		HashMap<Long, ReceiverState> per_source_map = receiver_map.get(from);
		if (per_source_map == null) return 0;
		return per_source_map.size();
	}

	private boolean is_completed(SocketAddress from, long message_id) {
		HashMap<Long, Long> per_source_map = completed_map.get(from);
		if (per_source_map == null) return false;
		return per_source_map.containsKey(message_id);
	}

	private void put_completed(SocketAddress from, long message_id, long expiry_nano) {
		HashMap<Long, Long> per_source_map = completed_map.get(from);
		if (per_source_map == null) {
			per_source_map = new HashMap<Long, Long>();
			completed_map.put(from, per_source_map);
		}
		per_source_map.put(message_id, expiry_nano);
	}

	//送信側の状態
	private static class SenderState {
		long message_id;
		InetSocketAddress dest;
		byte[] data;
		long reply_to_id;
		int k;
		int m;
		long block_total; //N
		long group_total; //G
		byte[] parity_data; //全グループのパリティ（G*m*64バイト）

		boolean waiting_ready = true; //true: 0x02待ち、false: 既読待ち
		long start_nano;
		long retransmit_deadline_nano;
		boolean response_since_send;
		int no_response_count;
		int round_count;
		boolean resend_request_received;
		TreeSet<Long> pending_resend_set = new TreeSet<Long>();
		long resend_deadline_nano; //0なら未設定
		boolean started; //輻輳制御で待機中はfalse
		boolean first_send_done; //初回送信（0x07まで）を送り切った
		long round_sent_count; //今のラウンドで送ったブロックパケット数
		long last_delivered_total; //前回フィードバック時点で受信側に届いていた累計（レート計測用）
		java.util.ArrayDeque<byte[]> pacing_queue = new java.util.ArrayDeque<byte[]>();
		java.util.HashSet<Long> queued_seq_set = new java.util.HashSet<Long>(); //ペーシングキューに入っているseq（重複再送の防止）
	}

	//受信側のグループ状態（ブロック到着時にそのグループ分だけ確保する）
	private static class GroupState {
		byte[][] data_block_list; //[i]、nullは未受信
		byte[][] parity_block_list; //[r]、nullは未受信。復元完了後は解放してnullにする
		int received_count; //受信済み実ブロック数
		boolean done;
	}

	//受信側の状態
	private static class ReceiverState {
		SocketAddress from;
		long message_id;
		long reply_to_id;
		long size;
		int k;
		int m;
		long block_total; //N
		long group_total; //G

		//グループごとのブロック（到着したグループだけ保持する。0x01受信時点では確保しない）
		HashMap<Integer, GroupState> group_map = new HashMap<Integer, GroupState>();
		int done_group_count;

		boolean end_received;
		long grace_deadline_nano; //0x07受信後の欠け判定時刻。0なら未設定
		long last_activity_nano;
		long last_progress_nano;
		long resend_request_deadline_nano; //0x06再送時刻。0なら未設定
		boolean resend_request_sent;
		long last_stall_request_nano; //最後にスタール0x06を送った時刻
	}

	/**
	 * RNTP
	 * 
	 * @param port ポート番号
	 */
	public RNTP(int port) {
		this.PORT = port;
	}

	public void set_message_listener(MessageListener listener) {
		this.message_listener = listener;
	}

	public void set_send_listener(SendListener listener) {
		this.send_listener = listener;
	}

	public void set_default_k(int k) {
		if (k < 1 || k > 255) {
			throw new IllegalArgumentException("k out of range: " + k);
		}
		if (k + default_m > 255) {
			throw new IllegalArgumentException("k + m exceeds 255: " + k + " + " + default_m);
		}
		this.default_k = k;
	}

	public void set_default_m(int m) {
		if (m < 0 || m > 255) {
			throw new IllegalArgumentException("m out of range: " + m);
		}
		if (default_k + m > 255) {
			throw new IllegalArgumentException("k + m exceeds 255: " + default_k + " + " + m);
		}
		this.default_m = m;
	}

	public void set_max_message_size(long max_message_size) {
		this.max_message_size = max_message_size;
	}

	public void set_max_inflight_per_source(int max_inflight_per_source) {
		this.max_inflight_per_source = max_inflight_per_source;
	}

	public void set_congestion_control_enable(boolean enable) {
		this.congestion_control_enable = enable;
	}

	public void set_stall_resend_request_ms(long ms) {
		this.stall_resend_request_ms = ms;
	}

	//テスト用: 再送ラウンド上限の差し替え
	void set_max_round_count(int max_round_count) {
		this.max_round_count = max_round_count;
	}

	//タイマーの設定（テスト・調整用）
	void set_timer_ms(long retransmit_ms, long reorder_grace_ms, long end_loss_ms, long resend_request_ms, long no_progress_discard_ms, long no_communication_discard_ms, long completed_retention_ms, long total_timeout_ms) {
		this.retransmit_ms = retransmit_ms;
		this.reorder_grace_ms = reorder_grace_ms;
		this.end_loss_ms = end_loss_ms;
		this.resend_request_ms = resend_request_ms;
		this.no_progress_discard_ms = no_progress_discard_ms;
		this.no_communication_discard_ms = no_communication_discard_ms;
		this.completed_retention_ms = completed_retention_ms;
		this.total_timeout_ms = total_timeout_ms;
	}

	/**
	 * RNTPを開始します
	 */
	public void start() throws IOException {
		synchronized (lifecycle_lock) {
			if (channel != null) {
				throw new IllegalStateException("already started");
			}

			//ノンブロッキングのUDPチャンネルを開いて待ち受ける（bind失敗はここで例外）
			DatagramChannel new_channel = null;
			Selector new_selector = null;
			try {
				new_channel = DatagramChannel.open();
				new_channel.setOption(java.net.StandardSocketOptions.SO_REUSEADDR, true);
				new_channel.setOption(java.net.StandardSocketOptions.SO_RCVBUF, 8 * 1024 * 1024);
				new_channel.setOption(java.net.StandardSocketOptions.SO_SNDBUF, 8 * 1024 * 1024);
				new_channel.configureBlocking(false);
				new_channel.bind(new InetSocketAddress(PORT));

				new_selector = Selector.open();
				new_channel.register(new_selector, SelectionKey.OP_READ);
				System.out.println("[ RNTP ] SO_RCVBUF=" + new_channel.getOption(java.net.StandardSocketOptions.SO_RCVBUF) + " SO_SNDBUF=" + new_channel.getOption(java.net.StandardSocketOptions.SO_SNDBUF));
			} catch (IOException ex) {
				close_quietly(new_channel, new_selector);
				throw ex;
			} catch (RuntimeException ex) {
				close_quietly(new_channel, new_selector);
				throw ex;
			}

			channel = new_channel;
			selector = new_selector;
			stopping = false;
			loop_worker_enable = true;

			//イベントループ（受信・送信要求・タイマーを1スレッドで回す）
			final Selector loop_selector = new_selector;
			final DatagramChannel loop_channel = new_channel;
			loop_worker = new Thread(new Runnable() {
				@Override
				public void run() {
					event_loop(loop_selector, loop_channel);
				}
			});

			loop_worker.start();

			if (shutdown_hook_registered == false) {
				shutdown_hook_registered = true;
				Runtime.getRuntime().addShutdownHook(new Thread(new Runnable() {
					@Override
					public void run() {
						stop();
					}
				}));
			}
		}
	}

	private static void close_quietly(DatagramChannel close_channel, Selector close_selector) {
		try {
			if (close_channel != null) {
				close_channel.close();
			}
		} catch (IOException ex) {
			ex.printStackTrace();
			System.err.println("[ RNTP ] close() Error!");
		}
		try {
			if (close_selector != null) {
				close_selector.close();
			}
		} catch (IOException ex) {
			ex.printStackTrace();
			System.err.println("[ RNTP ] close() Error!");
		}
	}

	/**
	 * RNTPを停止します。進行中の送信と返信待ちは失敗として通知されます。
	 */
	public void stop() {
		Thread worker;
		DatagramChannel close_channel;
		Selector close_selector;
		synchronized (lifecycle_lock) {
			if (channel == null && loop_worker == null) return; //停止済み
			loop_worker_enable = false;
			stopping = true;
			worker = loop_worker;
			close_channel = channel;
			close_selector = selector;
		}

		if (close_selector != null) {
			close_selector.wakeup();
		}
		close_quietly(close_channel, close_selector);

		//イベントループの終了（in-flightの失敗通知まで）を待つ。ループスレッド自身からのstopでは待たない
		if (worker != null && worker != Thread.currentThread()) {
			try {
				worker.join(3000);
			} catch (InterruptedException ex) {
				Thread.currentThread().interrupt();
			}
		}

		synchronized (lifecycle_lock) {
			channel = null;
			selector = null;
			loop_worker = null;
		}
	}

	//イベントループ終了時にin-flightの送信と返信待ちを全て失敗として表面化する
	private void fail_all_inflight() {
		stopping = true;

		SendRequest request;
		while ((request = send_request_queue.poll()) != null) {
			fail_sender_immediate(request.message_id);
		}
		for (SenderState state : new ArrayList<SenderState>(sender_map.values())) {
			fail_sender(state);
		}
		sender_map.clear();
		receiver_map.clear();
		completed_map.clear();

		synchronized (waiter_map) {
			for (Waiter waiter : waiter_map.values()) {
				waiter.failed = true;
				waiter.latch.countDown();
			}
			waiter_map.clear();
		}
	}

	//メッセージIDを生成する（0は予約値なので生成し直す）
	private long generate_message_id() {
		long id;
		do {
			id = random.nextLong();
		} while (id == 0);
		return id;
	}

	/**
	 * 相手へ送る。返信は期待しない。成功・失敗はSendListenerで通知される。
	 * 
	 * @return メッセージID
	 */
	public long send(InetSocketAddress dest, byte[] data) {
		return send_internal(dest, data, 0);
	}

	/**
	 * 送信して返信を待つ（同期ブロック）。
	 * 
	 * @return 返信メッセージ。タイムアウト・送信失敗の場合はnull
	 */
	public RNTPMessage send_and_wait(InetSocketAddress dest, byte[] data, long timeout_ms) {
		long message_id = generate_message_id();
		Waiter waiter = new Waiter();
		synchronized (waiter_map) {
			waiter_map.put(message_id, waiter);
		}
		try {
			enqueue_send_request(message_id, dest, data, 0);
		} catch (RuntimeException ex) {
			synchronized (waiter_map) {
				waiter_map.remove(message_id);
			}
			throw ex;
		}

		try {
			waiter.latch.await(timeout_ms, TimeUnit.MILLISECONDS);
		} catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
		}
		synchronized (waiter_map) {
			waiter_map.remove(message_id);
		}
		if (waiter.failed) return null;
		return waiter.reply_message;
	}

	//RNTPMessage.reply()から呼ばれる返信送信
	public void send_reply(InetSocketAddress dest, byte[] data, long reply_to_id) {
		send_internal(dest, data, reply_to_id);
	}

	private long send_internal(InetSocketAddress dest, byte[] data, long reply_to_id) {
		long message_id = generate_message_id();
		enqueue_send_request(message_id, dest, data, reply_to_id);
		return message_id;
	}

	//送信要求を受け付ける。引数不正と未起動・停止中は即座に例外にする
	private void enqueue_send_request(long message_id, InetSocketAddress dest, byte[] data, long reply_to_id) {
		if (dest == null) {
			throw new NullPointerException("dest");
		}
		if (data == null) {
			throw new NullPointerException("data");
		}
		Selector wakeup_selector;
		synchronized (lifecycle_lock) {
			if (channel == null || stopping) {
				throw new IllegalStateException("not started");
			}
			send_request_queue.add(new SendRequest(message_id, dest, data, reply_to_id));
			wakeup_selector = selector;
		}
		if (wakeup_selector != null) {
			wakeup_selector.wakeup();
		}
	}

	//パケットを実際に送る（テストでは差し替える）
	void output_packet(byte[] data, SocketAddress dest) {
		stat_sent_packets++;
		DatagramChannel send_channel = channel;
		if (send_channel == null) return;
		try {
			//送信バッファが満杯で0が返ったら少し待って再試行する（取りこぼし防止）
			for (int attempt = 0; attempt < 20; attempt++) {
				if (send_channel.send(ByteBuffer.wrap(data), dest) > 0) return;
				java.util.concurrent.locks.LockSupport.parkNanos(50000);
			}
		} catch (IOException ex) {
			ex.printStackTrace();
			System.err.println("[ RNTP ] send() Error!");
		}
	}

	//受信パケットを注入する（テスト用。イベントループ側で処理する）
	void inject_packet(byte[] data, SocketAddress from) {
		inject_queue.add(new InjectedPacket(data, from));
		if (selector != null) {
			selector.wakeup();
		}
	}

	private static class InjectedPacket {
		final byte[] data;
		final SocketAddress from;

		InjectedPacket(byte[] data, SocketAddress from) {
			this.data = data;
			this.from = from;
		}
	}

	private final ConcurrentLinkedQueue<InjectedPacket> inject_queue = new ConcurrentLinkedQueue<InjectedPacket>();

	private void process_inject_queue() {
		InjectedPacket packet;
		while ((packet = inject_queue.poll()) != null) {
			try {
				process_packet(ByteBuffer.wrap(packet.data), packet.from);
			} catch (RuntimeException ex) {
				ex.printStackTrace();
				System.err.println("[ RNTP ] packet Error!");
			}
		}
	}

	//送信要求を処理して送信状態を作る
	private void process_send_request_queue() {
		SendRequest request;
		while ((request = send_request_queue.poll()) != null) {
			try {
				start_sender(request);
			} catch (RuntimeException ex) {
				ex.printStackTrace();
				System.err.println("[ RNTP ] start_sender Error!");
				fail_sender_immediate(request.message_id);
			}
		}
	}

	private void start_sender(SendRequest request) {
		int k = default_k;
		//セッターで検証済みだが、壊れた設定のまま符号化しないようここでも弾く
		if (k < 1 || k > 255) {
			fail_sender_immediate(request.message_id);
			return;
		}
		int m = current_m_for(request.dest, k);
		if (m < 0 || k + m > 255) {
			fail_sender_immediate(request.message_id);
			return;
		}

		//通し番号空間を超えるメッセージは即座にエラーとする（第9章）
		long block_total = (request.data.length + 63L) / 64L;
		long group_total = (block_total + k - 1) / k;
		if (group_total * (k + m) > 4294967296L) {
			fail_sender_immediate(request.message_id);
			return;
		}
		//パリティ全体がbyte配列に収まらないものは確保前に失敗にする
		if (group_total * (long) m * 64L > Integer.MAX_VALUE) {
			fail_sender_immediate(request.message_id);
			return;
		}

		SenderState state = new SenderState();
		state.message_id = request.message_id;
		state.dest = request.dest;
		state.data = request.data;
		state.reply_to_id = request.reply_to_id;
		state.k = k;
		state.m = m;
		state.block_total = block_total;
		state.group_total = group_total;
		state.start_nano = System.nanoTime();

		//グループごとにパリティを生成する（元データから直接読み、末尾はゼロ埋め扱い）
		state.parity_data = new byte[(int) (group_total * m * 64)];
		for (int g = 0; g < group_total; g++) {
			ReedSolomon.encode_from(request.data, g * k, k, m, 64, state.parity_data, g * m * 64);
		}

		sender_map.put(state.message_id, state);

		//輻輳制御が有効なら同時送信上限まで待機させる
		if (congestion_control_enable && count_started_sender(request.dest) >= congestion_limit_for(request.dest)) {
			state.started = false;
			return;
		}
		begin_sender(state);
	}

	//0x01を送って送信を開始する
	private void begin_sender(SenderState state) {
		state.started = true;
		state.start_nano = System.nanoTime();
		send_start_packet(state);
		state.response_since_send = false;
		state.retransmit_deadline_nano = System.nanoTime() + jittered_retransmit_nano();
	}

	private int count_started_sender(InetSocketAddress dest) {
		int count = 0;
		for (SenderState state : sender_map.values()) {
			if (state.started && state.dest.equals(dest)) count++;
		}
		return count;
	}

	private int congestion_limit_for(InetSocketAddress dest) {
		CongestionState congestion = congestion_map.get(dest);
		if (congestion == null) {
			congestion = new CongestionState();
			congestion_map.put(dest, congestion);
		}
		return congestion.inflight_limit;
	}

	//宛先の現在のm（適応m適用後）
	private int current_m_for(InetSocketAddress dest, int k) {
		AdaptiveState adaptive = adaptive_map.get(dest);
		if (adaptive == null) {
			adaptive = new AdaptiveState(default_m);
			adaptive_map.put(dest, adaptive);
		}
		int m = adaptive.current_m;
		if (m > 10) m = 10;
		if (k + m > 255) m = 255 - k;
		return m;
	}

	//再送間隔（5秒±10%ジッタ）
	private long jittered_retransmit_nano() {
		double factor = 0.9 + random.nextDouble() * 0.2;
		return (long) (retransmit_ms * 1000000.0 * factor);
	}

	//期待集合の通し番号かどうか
	private boolean is_expected_seq(long seq, long block_total, int k, int m) {
		long group_total = (block_total + k - 1) / k;
		if (group_total == 0) return false;
		long g = seq / (k + m);
		if (g >= group_total) return false;
		long t = seq % (k + m);
		if (t < k) {
			return t < Math.min(k, block_total - g * k);
		}
		return t - k < m;
	}

	//通し番号のパケットを組み立てる
	private byte[] build_block_packet(SenderState state, long seq) {
		int k = state.k;
		int m = state.m;
		long g = seq / (k + m);
		long t = seq % (k + m);

		byte[] packet = new byte[77];
		packet[0] = (byte) (t < k ? 0x03 : 0x04);
		put_long_be(packet, 1, state.message_id);
		put_int_be(packet, 9, (int) seq);
		if (t < k) {
			int offset = (int) ((g * k + t) * 64);
			int length = Math.min(64, state.data.length - offset);
			if (length > 0) {
				System.arraycopy(state.data, offset, packet, 13, length);
			}
		} else {
			System.arraycopy(state.parity_data, (int) ((g * m + (t - k)) * 64), packet, 13, 64);
		}
		return packet;
	}

	private static void put_long_be(byte[] data, int offset, long value) {
		for (int i = 7; i >= 0; i--) {
			data[offset + i] = (byte) value;
			value >>>= 8;
		}
	}

	private static void put_int_be(byte[] data, int offset, int value) {
		for (int i = 3; i >= 0; i--) {
			data[offset + i] = (byte) value;
			value >>>= 8;
		}
	}

	private static long get_long_be(byte[] data, int offset) {
		long value = 0;
		for (int i = 0; i < 8; i++) {
			value = (value << 8) | (data[offset + i] & 0xFFL);
		}
		return value;
	}

	private static long get_uint_be(byte[] data, int offset) {
		long value = 0;
		for (int i = 0; i < 4; i++) {
			value = (value << 8) | (data[offset + i] & 0xFFL);
		}
		return value;
	}

	//0x01を送る
	private void send_start_packet(SenderState state) {
		ByteBuffer buffer = ByteBuffer.allocate(28).order(ByteOrder.BIG_ENDIAN);
		buffer.put((byte) 0x01);
		buffer.put((byte) 0x01);
		buffer.putLong(state.message_id);
		buffer.putLong(state.reply_to_id);
		buffer.putLong(state.data.length);
		buffer.put((byte) state.k);
		buffer.put((byte) state.m);
		output_packet(buffer.array(), state.dest);
	}

	//全ブロックと0x07を送る
	private void send_all_block(SenderState state) {
		int k = state.k;
		int m = state.m;
		for (long g = 0; g < state.group_total; g++) {
			long real_count = Math.min(k, state.block_total - g * k);
			for (long i = 0; i < real_count; i++) {
				enqueue_block_packet(state, build_block_packet(state, g * (k + m) + i));
			}
			for (int r = 0; r < m; r++) {
				enqueue_block_packet(state, build_block_packet(state, g * (k + m) + k + r));
			}
		}
		enqueue_block_packet(state, build_simple_packet(0x07, state.message_id));
		if (congestion_control_enable == false) {
			state.first_send_done = true;
		}
	}

	//ブロックパケットを送る（輻輳制御ON時はペーシングキューへ）
	private void enqueue_block_packet(SenderState state, byte[] packet) {
		state.round_sent_count++;
		if (congestion_control_enable) {
			if (packet.length == 77) {
				long seq = ((long) (packet[9] & 0xFF) << 24) | ((long) (packet[10] & 0xFF) << 16) | ((long) (packet[11] & 0xFF) << 8) | (packet[12] & 0xFF);
				state.queued_seq_set.add(seq);
			}
			state.pacing_queue.add(packet);
		} else {
			output_packet(packet, state.dest);
		}
	}

	//ペーシング: 宛先ごとにパケット窓のレートで滑らかに送る（1回の呼び出しで最大4ms分）
	private void process_pacing() {
		pacing_remains = false;
		if (congestion_control_enable == false) return;
		long slice_deadline = System.nanoTime() + 4 * 1000000L;

		for (java.util.Map.Entry<SocketAddress, CongestionState> entry : congestion_map.entrySet()) {
			CongestionState congestion = entry.getValue();

			ArrayList<SenderState> sender_list = new ArrayList<SenderState>();
			for (SenderState state : sender_map.values()) {
				if (state.dest.equals(entry.getKey())) sender_list.add(state);
			}
			boolean remains = false;
			for (SenderState state : sender_list) {
				if (state.pacing_queue.isEmpty() == false) remains = true;
			}
			if (remains == false) {
				for (SenderState state : sender_list) {
					if (state.waiting_ready == false) state.first_send_done = true;
				}
				continue;
			}

			//トークンバケット: 経過時間に応じて窓のレートで補充する（上限は窓1つ分）
			while (true) {
				long now = System.nanoTime();
				if (congestion.last_pacing_nano == 0) congestion.last_pacing_nano = now;
				double refill = (double) congestion.packet_window * (now - congestion.last_pacing_nano) / 10000000.0;
				congestion.pacing_tokens = Math.min(Math.max(4, congestion.packet_window / 100), congestion.pacing_tokens + refill);
				congestion.last_pacing_nano = now;

				int budget = (int) congestion.pacing_tokens;
				int budget_start = budget;
				while (budget > 0) {
					boolean progressed = false;
					for (SenderState state : sender_list) {
						if (budget <= 0) break;
						if (state.pacing_queue.isEmpty() == false) {
							byte[] packet = state.pacing_queue.poll();
							if (packet.length == 77) {
								long seq = ((long) (packet[9] & 0xFF) << 24) | ((long) (packet[10] & 0xFF) << 16) | ((long) (packet[11] & 0xFF) << 8) | (packet[12] & 0xFF);
								state.queued_seq_set.remove(seq);
							}
							output_packet(packet, state.dest);
							budget--;
							progressed = true;
						}
					}
					if (progressed == false) break;
				}
				congestion.pacing_tokens -= (budget_start - budget);

				remains = false;
				for (SenderState state : sender_list) {
					if (state.pacing_queue.isEmpty() == false) {
						remains = true;
					} else if (state.waiting_ready == false) {
						state.first_send_done = true;
					}
				}
				if (remains == false) break;

				now = System.nanoTime();
				if (now >= slice_deadline) break;
				//次のトークンまで待つ（パケット間隔分）
				long ns_per_packet = 10000000L / Math.max(1, congestion.packet_window);
				long park_ns = Math.min(ns_per_packet, slice_deadline - now);
				if (park_ns > 0) java.util.concurrent.locks.LockSupport.parkNanos(park_ns);
			}
			if (remains) pacing_remains = true;
		}
	}

	//輻輳制御: 届いたパケットの累計から直近1秒の実効レートを測り、窓を直接合わせる
	private void congestion_rate_sample(CongestionState congestion, long delivered_delta) {
		long now = System.nanoTime();
		congestion.cumulative_delivered += delivered_delta;
		congestion.rate_history.addLast(new long[] { now, congestion.cumulative_delivered });
		while (congestion.rate_history.size() > 1 && now - congestion.rate_history.peekFirst()[0] > 1000000000L) {
			congestion.rate_history.pollFirst();
		}
		long[] oldest = congestion.rate_history.peekFirst();
		long span = now - oldest[0];
		if (span < 500 * 1000000L) return;

		double rate_pps = (double) (congestion.cumulative_delivered - oldest[1]) * 1000000000.0 / (double) span;

		//窓はレートの25%増しを狙う（探りを入れる）。1回で動かす幅は0.8〜2倍まで
		int target = (int) (rate_pps * 0.0125);
		int low = congestion.packet_window * 9 / 10;
		int high = congestion.packet_window * 2;
		if (target < low) target = low;
		if (target > high) target = high;
		if (target < 50) target = 50;
		if (target > 4000) target = 4000;
		congestion.packet_window = target;
	}

	//輻輳制御: 既読では届いた増分をレート計測へ入れる
	private void congestion_on_success(SenderState state) {
		if (congestion_control_enable == false) return;
		CongestionState congestion = congestion_map.get(state.dest);
		if (congestion == null) return;
		if (congestion.inflight_limit < 48) congestion.inflight_limit++;
		congestion.packet_window = Math.min(4000, congestion.packet_window + Math.max(5, congestion.packet_window / 10));
		long delivered_total = state.group_total * (state.k + state.m);
		congestion_rate_sample(congestion, delivered_total - state.last_delivered_total);
		state.last_delivered_total = delivered_total;
	}

	//輻輳制御: 再送要求では届いた増分をレート計測へ入れ、欠損が重いときだけ窓を狭める
	private void congestion_on_resend(SenderState state, int missing_count, long round_sent_count) {
		if (congestion_control_enable == false) return;
		CongestionState congestion = congestion_map.get(state.dest);
		if (congestion == null) return;

		//受信側に届いている累計は「全ブロック数 - 欠けているデータブロック数」で近似する
		long delivered_total = state.group_total * (state.k + state.m) - missing_count;
		long delta = delivered_total - state.last_delivered_total;
		if (delta < 0) delta = 0;
		congestion_rate_sample(congestion, delta);
		state.last_delivered_total = delivered_total;

		//欠損率が高いときは窓を割り引く（パリティの欠損は見積もりに見えないため）
		if (round_sent_count >= 100) {
			double loss_ratio = (double) missing_count / (double) round_sent_count;
			if (loss_ratio > 1.0) loss_ratio = 1.0;
			if (loss_ratio < 0.02) {
				congestion.packet_window = Math.min(4000, congestion.packet_window + Math.max(5, congestion.packet_window / 10));
			}
			long now = System.nanoTime();
			if (loss_ratio > 0.15 && now - congestion.last_shrink_nano >= 500 * 1000000L) {
				congestion.last_shrink_nano = now;
				stat_congestion_shrinks++;
				congestion.packet_window = Math.max(50, (int) (congestion.packet_window * (1.0 - loss_ratio / 2)));
			}
		}
	}

	//輻輳制御: 再送要求・タイムアウトで窓を狭める（短時間の連続縮小は間引く）
	private void congestion_on_loss(InetSocketAddress dest) {
		if (congestion_control_enable == false) return;
		CongestionState congestion = congestion_map.get(dest);
		if (congestion == null) return;
		long now = System.nanoTime();
		if (now - congestion.last_shrink_nano < 200 * 1000000L) return;
		congestion.last_shrink_nano = now;
		congestion.inflight_limit = Math.max(1, congestion.inflight_limit / 2);
		congestion.packet_window = Math.max(50, congestion.packet_window / 2);
		stat_congestion_shrinks++;
	}

	//9バイトの単純信号（0x02/0x05/0x07）を組み立てる
	private byte[] build_simple_packet(int type, long message_id) {
		ByteBuffer buffer = ByteBuffer.allocate(9).order(ByteOrder.BIG_ENDIAN);
		buffer.put((byte) type);
		buffer.putLong(message_id);
		return buffer.array();
	}

	//9バイトの単純信号（0x02/0x05/0x07）を送る
	private void send_simple_packet(int type, long message_id, SocketAddress dest) {
		output_packet(build_simple_packet(type, message_id), dest);
	}

	//利用側リスナーの例外でイベントループを落とさないための通知口
	private void notify_send_success(long message_id) {
		if (send_listener == null) return;
		try {
			send_listener.on_send_success(message_id);
		} catch (RuntimeException ex) {
			ex.printStackTrace();
			System.err.println("[ RNTP ] send_listener Error!");
		}
	}

	private void notify_send_failure(long message_id) {
		if (send_listener == null) return;
		try {
			send_listener.on_send_failure(message_id);
		} catch (RuntimeException ex) {
			ex.printStackTrace();
			System.err.println("[ RNTP ] send_listener Error!");
		}
	}

	//送信成功
	private void succeed_sender(SenderState state) {
		sender_map.remove(state.message_id);

		//適応m: 再送要求のない完了が続いたら緩やかに下げる
		AdaptiveState adaptive = adaptive_map.get(state.dest);
		if (adaptive != null) {
			if (state.resend_request_received == false) {
				adaptive.clean_streak++;
				if (adaptive.clean_streak >= 50 && adaptive.current_m > default_m) {
					adaptive.current_m--;
					adaptive.clean_streak = 0;
				}
			} else {
				adaptive.clean_streak = 0;
			}
		}

		congestion_on_success(state);

		notify_send_success(state.message_id);
		start_waiting_sender(state.dest);
	}

	//送信失敗
	private void fail_sender(SenderState state) {
		sender_map.remove(state.message_id);

		congestion_on_loss(state.dest);

		Waiter waiter;
		synchronized (waiter_map) {
			waiter = waiter_map.get(state.message_id);
		}
		if (waiter != null) {
			waiter.failed = true;
			waiter.latch.countDown();
		}
		notify_send_failure(state.message_id);
		start_waiting_sender(state.dest);
	}

	private void fail_sender_immediate(long message_id) {
		Waiter waiter;
		synchronized (waiter_map) {
			waiter = waiter_map.get(message_id);
		}
		if (waiter != null) {
			waiter.failed = true;
			waiter.latch.countDown();
		}
		notify_send_failure(message_id);
	}

	//輻輳制御で待機中の送信を開始する
	private void start_waiting_sender(InetSocketAddress dest) {
		if (stopping) return;
		if (congestion_control_enable == false) return;
		for (SenderState state : sender_map.values()) {
			if (state.started == false && state.dest.equals(dest)) {
				if (count_started_sender(dest) >= congestion_limit_for(dest)) return;
				begin_sender(state);
			}
		}
	}

	//再送ラウンドを数え、上限に達したら失敗にする
	private boolean count_round(SenderState state) {
		state.round_count++;
		long elapsed_ms = (System.nanoTime() - state.start_nano) / 1000000L;
		if (state.round_count >= max_round_count || elapsed_ms >= total_timeout_ms) {
			fail_sender(state);
			return false;
		}
		return true;
	}

	//受信したパケットを種別で振り分ける
	private void process_packet(ByteBuffer buffer, SocketAddress from) {
		stat_received_packets++;
		int length = buffer.remaining();
		if (length < 9) return;
		try {
			process_packet_inner(buffer, from);
		} catch (RuntimeException ex) {
			ex.printStackTrace();
			System.err.println("[ RNTP ] packet Error!");
		}
	}

	private void process_packet_inner(ByteBuffer buffer, SocketAddress from) {
		int length = buffer.remaining();

		int type = buffer.get(0) & 0xFF;
		switch (type) {
			//送信開始
			case 0x01: {
				process_start_packet(buffer, from);
				break;
			}

			//受信準備完了
			case 0x02: {
				if (length != 9) break;
				long message_id = buffer.getLong(1);
				process_ready_packet(message_id, from);
				break;
			}

			//データ
			case 0x03: {
				process_block_packet(buffer, from, false);
				break;
			}

			//パリティ
			case 0x04: {
				process_block_packet(buffer, from, true);
				break;
			}

			//既読
			case 0x05: {
				if (length != 9) break;
				long message_id = buffer.getLong(1);
				process_receipt_packet(message_id, from);
				break;
			}

			//再送要求
			case 0x06: {
				process_resend_request_packet(buffer, from);
				break;
			}

			//送信終了
			case 0x07: {
				if (length != 9) break;
				long message_id = buffer.getLong(1);
				process_end_packet(message_id, from);
				break;
			}

			default: {
				//未知の信号タイプは無視する
				break;
			}
		}
	}

	//送信側: 0x02受信
	private void process_ready_packet(long message_id, SocketAddress from) {
		SenderState state = sender_map.get(message_id);
		if (state == null || state.started == false) return;
		if (state.dest.equals(from) == false) return;

		state.response_since_send = true;
		state.no_response_count = 0;

		if (state.waiting_ready) {
			state.waiting_ready = false;
			send_all_block(state);
		} else {
			//既読待ち中の0x02は0x07未達を意味するので全パケットを再送する
			//（ペーシングで未送信が残っている間は重ねない）
			if (state.pacing_queue.isEmpty()) {
				if (count_round(state) == false) return;
				send_all_block(state);
			}
		}
		state.retransmit_deadline_nano = System.nanoTime() + jittered_retransmit_nano();
	}

	//送信側: 0x05受信
	private void process_receipt_packet(long message_id, SocketAddress from) {
		SenderState state = sender_map.get(message_id);
		if (state == null || state.started == false) return;
		if (state.dest.equals(from) == false) return;
		succeed_sender(state);
	}

	//送信側: 0x06受信
	private void process_resend_request_packet(ByteBuffer buffer, SocketAddress from) {
		int length = buffer.remaining();
		if (length < 13) return;
		long message_id = buffer.getLong(1);
		long count = buffer.getInt(9) & 0xFFFFFFFFL;
		if (count == 0) return;
		if (length != 13 + 4 * count) return;

		SenderState state = sender_map.get(message_id);
		if (state == null || state.started == false) return;
		if (state.dest.equals(from) == false) return;

		state.response_since_send = true;
		state.no_response_count = 0;
		state.resend_request_received = true;

		//適応m: 0x06を受けたら以後のメッセージのmを即時1増やす
		//（輻輳制御と競合する場合は輻輳制御を優先し、適応mは増やさない）
		if (congestion_control_enable == false) {
			AdaptiveState adaptive = adaptive_map.get(state.dest);
			if (adaptive != null) {
				int cap = Math.min(10, 255 - state.k);
				if (adaptive.current_m < cap) adaptive.current_m++;
			}
		}

		//名指し番号の和集合をためて、少し待ってからまとめて再送する
		for (long i = 0; i < count; i++) {
			long seq = buffer.getInt((int) (13 + 4 * i)) & 0xFFFFFFFFL;
			if (is_expected_seq(seq, state.block_total, state.k, state.m)) {
				state.pending_resend_set.add(seq);
			}
		}
		if (state.pending_resend_set.isEmpty() == false && state.resend_deadline_nano == 0) {
			state.resend_deadline_nano = System.nanoTime() + resend_coalesce_ms * 1000000L;
		}
	}

	//送信側: たまった再送要求を送る
	private void flush_pending_resend(SenderState state) {
		state.resend_deadline_nano = 0;
		if (state.pending_resend_set.isEmpty()) return;
		stat_resend_rounds++;
		if (state.first_send_done && count_round(state) == false) return;

		//既に送信キューにある分は再送しない（スタール0x06の重複要求対策）
		state.pending_resend_set.removeAll(state.queued_seq_set);
		if (state.pending_resend_set.isEmpty()) {
			state.round_sent_count = 0;
			return;
		}
		congestion_on_resend(state, state.pending_resend_set.size(), state.round_sent_count);
		state.round_sent_count = 0;
		for (Long seq : state.pending_resend_set) {
			enqueue_block_packet(state, build_block_packet(state, seq));
		}
		state.pending_resend_set.clear();
		enqueue_block_packet(state, build_simple_packet(0x07, state.message_id));
		state.retransmit_deadline_nano = System.nanoTime() + jittered_retransmit_nano();
	}

	//受信側: 0x01受信
	private void process_start_packet(ByteBuffer buffer, SocketAddress from) {
		if (buffer.remaining() != 28) return;

		int version = buffer.get(1) & 0xFF;
		long message_id = buffer.getLong(2);
		long reply_message_id = buffer.getLong(10);
		long size = buffer.getLong(18);
		int k_count = buffer.get(26) & 0xFF;
		int m_count = buffer.get(27) & 0xFF;

		//重複0x01への3分岐応答
		if (is_completed(from, message_id)) {
			send_simple_packet(0x05, message_id, from);
			return;
		}
		ReceiverState existing = get_receiver(from, message_id);
		if (existing != null) {
			if (existing.size != size || existing.k != k_count || existing.m != m_count) {
				//サイズ/k/mの異なる0x01は先のものを保持して無視する
				return;
			}
			existing.last_activity_nano = System.nanoTime();
			if (existing.end_received) {
				send_missing_request(existing);
			} else {
				send_simple_packet(0x02, message_id, from);
			}
			return;
		}

		//第8章の検証（通らなければ沈黙＝拒否）
		if (version != 0x01) return;
		if (message_id == 0) return;
		if (k_count == 0) return;
		if (k_count + m_count > 255) return;
		if (Long.compareUnsigned(size, max_message_size) > 0) return;

		long block_total = (size + 63) / 64;
		long group_total = (block_total + k_count - 1) / k_count;
		if (group_total * (k_count + m_count) > 4294967296L) return;
		//組み立て用byte配列とグループ番号の範囲を超えるものは受け付けない
		if (size > Integer.MAX_VALUE) return;
		if (group_total > Integer.MAX_VALUE) return;

		//送信元ごとの同時進行中メッセージ数の上限
		if (count_receiver(from) >= max_inflight_per_source) return;

		ReceiverState state = new ReceiverState();
		state.from = from;
		state.message_id = message_id;
		state.reply_to_id = reply_message_id;
		state.size = size;
		state.k = k_count;
		state.m = m_count;
		state.block_total = block_total;
		state.group_total = group_total;
		//グループ配列はここでは確保しない（ブロック到着時にグループ単位で確保する。第6.9節）
		state.last_activity_nano = System.nanoTime();
		state.last_progress_nano = state.last_activity_nano;

		put_receiver(state);
		send_simple_packet(0x02, message_id, from);
	}

	//受信側: 0x03/0x04受信
	private void process_block_packet(ByteBuffer buffer, SocketAddress from, boolean is_parity) {
		if (buffer.remaining() != 77) return;
		long message_id = buffer.getLong(1);
		long seq = buffer.getInt(9) & 0xFFFFFFFFL;

		ReceiverState state = get_receiver(from, message_id);
		if (state == null) return;

		int k = state.k;
		int m = state.m;
		if (is_expected_seq(seq, state.block_total, k, m) == false) return;

		int g = (int) (seq / (k + m));
		int t = (int) (seq % (k + m));
		boolean seq_is_parity = t >= k;
		if (seq_is_parity != is_parity) return;

		state.last_activity_nano = System.nanoTime();

		//グループはブロック到着時にそのグループ分だけ確保する
		GroupState group = state.group_map.get(g);
		if (group != null && group.done) return;
		if (group == null) {
			group = new GroupState();
			group.data_block_list = new byte[k][];
			group.parity_block_list = new byte[m][];
			state.group_map.put(g, group);
		}

		byte[] body = new byte[64];
		buffer.get(13, body);
		boolean is_new = false;
		if (seq_is_parity) {
			if (group.parity_block_list[t - k] == null) {
				group.parity_block_list[t - k] = body;
				is_new = true;
			}
		} else {
			if (group.data_block_list[t] == null) {
				group.data_block_list[t] = body;
				is_new = true;
			}
		}
		if (is_new == false) return;
		group.received_count++;

		state.last_progress_nano = state.last_activity_nano;
		//進展後も未完了なら、無進展2秒の0x06再送見張りを再開する
		if (state.end_received && state.resend_request_sent) {
			state.resend_request_deadline_nano = state.last_activity_nano + resend_request_ms * 1000000L;
		} else {
			state.resend_request_deadline_nano = 0;
		}

		//グループの復元と完了判定を試みる
		if (try_decode_group(state, g, group)) {
			group.done = true;
			group.parity_block_list = null; //復元済みグループのパリティは解放する
			state.done_group_count++;
		}
		if (state.done_group_count == state.group_total) {
			complete_receiver(state);
		}
	}

	//グループの復元を試みる。揃えばtrue
	private boolean try_decode_group(ReceiverState state, int g, GroupState group) {
		int k = state.k;
		int m = state.m;
		long real_count = Math.min(k, state.block_total - (long) g * k);

		//実ブロックがk'個未満なら復元できない（ダミーは既知ゼロとして数に入れない）
		if (group.received_count < real_count) return false;

		//データが全部揃っていれば復号不要
		boolean all_data = true;
		for (int i = 0; i < real_count; i++) {
			if (group.data_block_list[i] == null) all_data = false;
		}
		if (all_data) return true;

		//k行を集める（データ行・パリティ行・ダミー行）
		ArrayList<byte[]> row_block_list = new ArrayList<byte[]>();
		ArrayList<Integer> row_index_list = new ArrayList<Integer>();
		ArrayList<Boolean> row_is_parity_list = new ArrayList<Boolean>();
		for (int i = 0; i < k; i++) {
			if (row_block_list.size() >= k) break;
			if (i < real_count) {
				if (group.data_block_list[i] != null) {
					row_block_list.add(group.data_block_list[i]);
					row_index_list.add(i);
					row_is_parity_list.add(false);
				}
			} else {
				//ゼロ埋めダミーは既知
				row_block_list.add(new byte[64]);
				row_index_list.add(i);
				row_is_parity_list.add(false);
			}
		}
		for (int r = 0; r < m && row_block_list.size() < k; r++) {
			if (group.parity_block_list[r] != null) {
				row_block_list.add(group.parity_block_list[r]);
				row_index_list.add(r);
				row_is_parity_list.add(true);
			}
		}
		if (row_block_list.size() < k) return false;

		int[] index_array = new int[k];
		boolean[] parity_array = new boolean[k];
		for (int i = 0; i < k; i++) {
			index_array[i] = row_index_list.get(i);
			parity_array[i] = row_is_parity_list.get(i);
		}
		stat_decodes++;
		byte[][] decoded = ReedSolomon.decode(row_block_list.toArray(new byte[0][]), index_array, parity_array, k, m, 64);
		if (decoded == null) return false;

		for (int i = 0; i < real_count; i++) {
			group.data_block_list[i] = decoded[i];
		}
		return true;
	}

	//受信側: 0x07受信
	private void process_end_packet(long message_id, SocketAddress from) {
		ReceiverState state = get_receiver(from, message_id);
		if (state == null) return;

		state.last_activity_nano = System.nanoTime();
		if (state.end_received == false) {
			state.end_received = true;
			if (state.group_total == 0) {
				complete_receiver(state);
				return;
			}
			state.grace_deadline_nano = System.nanoTime() + reorder_grace_ms * 1000000L;
		}
	}

	//欠けているデータブロック番号を0x06で名指しする
	private void send_missing_request(ReceiverState state) {
		ArrayList<Long> missing_list = new ArrayList<Long>();
		for (int g = 0; g < state.group_total; g++) {
			GroupState group = state.group_map.get(g);
			if (group != null && group.done) continue;
			long real_count = Math.min(state.k, state.block_total - (long) g * state.k);
			for (int i = 0; i < real_count; i++) {
				if (group == null || group.data_block_list[i] == null) {
					missing_list.add((long) g * (state.k + state.m) + i);
				}
			}
		}
		if (missing_list.isEmpty()) return;

		//1200バイト（最大296個）ごとに分けて送る
		for (int offset = 0; offset < missing_list.size(); offset += 296) {
			int count = Math.min(296, missing_list.size() - offset);
			ByteBuffer buffer = ByteBuffer.allocate(13 + 4 * count).order(ByteOrder.BIG_ENDIAN);
			buffer.put((byte) 0x06);
			buffer.putLong(state.message_id);
			buffer.putInt(count);
			for (int i = 0; i < count; i++) {
				buffer.putInt(missing_list.get(offset + i).intValue());
			}
			output_packet(buffer.array(), state.from);
		}

		state.resend_request_sent = true;
		state.resend_request_deadline_nano = System.nanoTime() + resend_request_ms * 1000000L;
	}

	//受信完了: 組み立てて0x05を送り、利用側へ渡す
	private void complete_receiver(ReceiverState state) {
		remove_receiver(state.from, state.message_id);
		put_completed(state.from, state.message_id, System.nanoTime() + completed_retention_ms * 1000000L);

		byte[] data = new byte[(int) state.size];
		for (int g = 0; g < state.group_total; g++) {
			GroupState group = state.group_map.get(g);
			long real_count = Math.min(state.k, state.block_total - (long) g * state.k);
			for (int i = 0; i < real_count; i++) {
				int offset = (g * state.k + i) * 64;
				int length = Math.min(64, (int) state.size - offset);
				System.arraycopy(group.data_block_list[i], 0, data, offset, length);
			}
		}

		send_simple_packet(0x05, state.message_id, state.from);

		RNTPMessage message = new RNTPMessage((InetSocketAddress) state.from, data, state.message_id, state.reply_to_id);
		message.set_node(this);

		//返信待ちがあればそちらへ渡す
		Waiter waiter = null;
		if (state.reply_to_id != 0) {
			synchronized (waiter_map) {
				waiter = waiter_map.get(state.reply_to_id);
			}
		}
		if (waiter != null) {
			waiter.reply_message = message;
			waiter.latch.countDown();
			return;
		}
		if (message_listener != null) {
			try {
				message_listener.on_message(message);
			} catch (RuntimeException ex) {
				ex.printStackTrace();
				System.err.println("[ RNTP ] message_listener Error!");
			}
		}
	}

	//一番近いタイマー期限（nanoTime）
	private long nearest_deadline_nano() {
		long nearest = Long.MAX_VALUE;

		for (SenderState state : sender_map.values()) {
			if (state.started == false) continue;
			nearest = Math.min(nearest, state.retransmit_deadline_nano);
			if (state.resend_deadline_nano != 0) {
				nearest = Math.min(nearest, state.resend_deadline_nano);
			}
		}
		for (HashMap<Long, ReceiverState> per_source_map : receiver_map.values()) {
		for (ReceiverState state : per_source_map.values()) {
			if (state.grace_deadline_nano != 0) {
				nearest = Math.min(nearest, state.grace_deadline_nano);
			}
			if (state.resend_request_deadline_nano != 0) {
				nearest = Math.min(nearest, state.resend_request_deadline_nano);
			}
			if (state.end_received == false) {
				nearest = Math.min(nearest, state.last_activity_nano + end_loss_ms * 1000000L);
				if (stall_resend_request_ms > 0) {
					nearest = Math.min(nearest, state.last_progress_nano + stall_resend_request_ms * 1000000L);
				}
			}
			if (state.resend_request_sent) {
				nearest = Math.min(nearest, state.last_progress_nano + no_progress_discard_ms * 1000000L);
			}
			nearest = Math.min(nearest, state.last_activity_nano + no_communication_discard_ms * 1000000L);
		}
		}
		for (HashMap<Long, Long> per_source_map : completed_map.values()) {
			for (Long expiry : per_source_map.values()) {
				nearest = Math.min(nearest, expiry);
			}
		}
		if (congestion_control_enable) {
			for (java.util.Map.Entry<SocketAddress, CongestionState> entry : congestion_map.entrySet()) {
				for (SenderState state : sender_map.values()) {
					if (state.dest.equals(entry.getKey()) && state.pacing_queue.isEmpty() == false) {
						nearest = Math.min(nearest, entry.getValue().next_pacing_nano);
						break;
					}
				}
			}
		}

		return nearest;
	}

	private long next_timer_wait_ms(long nearest) {
		if (nearest == Long.MAX_VALUE) return 1000;
		long wait_nano = nearest - System.nanoTime();
		if (wait_nano <= 0) return 0;
		return (wait_nano + 999999L) / 1000000L;
	}

	//期限が来たタイマーの処理
	private void process_timers() {
		long now = System.nanoTime();

		//送信側
		for (SenderState state : new ArrayList<SenderState>(sender_map.values())) {
			try {
				process_sender_timer(state, now);
			} catch (RuntimeException ex) {
				ex.printStackTrace();
				System.err.println("[ RNTP ] sender timer Error!");
				if (sender_map.containsKey(state.message_id)) {
					fail_sender(state);
				}
			}
		}

		//受信側
		ArrayList<ReceiverState> receiver_state_list = new ArrayList<ReceiverState>();
		for (HashMap<Long, ReceiverState> per_source_map : receiver_map.values()) {
			receiver_state_list.addAll(per_source_map.values());
		}
		for (ReceiverState state : receiver_state_list) {
			try {
				process_receiver_timer(state, now);
			} catch (RuntimeException ex) {
				ex.printStackTrace();
				System.err.println("[ RNTP ] receiver timer Error!");
			}
		}

		//完了保持の期限切れ
		Iterator<java.util.Map.Entry<SocketAddress, HashMap<Long, Long>>> source_iterator = completed_map.entrySet().iterator();
		while (source_iterator.hasNext()) {
			java.util.Map.Entry<SocketAddress, HashMap<Long, Long>> source_entry = source_iterator.next();
			Iterator<java.util.Map.Entry<Long, Long>> iterator = source_entry.getValue().entrySet().iterator();
			while (iterator.hasNext()) {
				if (now >= iterator.next().getValue()) {
					iterator.remove();
				}
			}
			if (source_entry.getValue().isEmpty()) {
				source_iterator.remove();
			}
		}
	}

	private void process_sender_timer(SenderState state, long now) {
		if (sender_map.containsKey(state.message_id) == false) return;
		if (state.started == false) return;

		if (state.resend_deadline_nano != 0 && now >= state.resend_deadline_nano) {
			flush_pending_resend(state);
			if (sender_map.containsKey(state.message_id) == false) return;
		}

		if (now >= state.retransmit_deadline_nano) {
			if (state.pacing_queue.isEmpty() == false) {
				//まだ送り切っていないので再送はせず期限を延ばす
				state.retransmit_deadline_nano = now + jittered_retransmit_nano();
				return;
			}
			if (state.response_since_send == false) {
				state.no_response_count++;
				if (state.no_response_count >= max_no_response_count) {
					fail_sender(state);
					return;
				}
			}
			if (count_round(state) == false) return;
			//応答が来ている間の再送タイマーは制御パケット欠落の回復であって経路の輻輳ではないので、窓は狭めない
			if (state.response_since_send == false) congestion_on_loss(state.dest);
			send_start_packet(state);
			state.response_since_send = false;
			state.retransmit_deadline_nano = now + jittered_retransmit_nano();
		}
	}

	private void process_receiver_timer(ReceiverState state, long now) {
		if (get_receiver(state.from, state.message_id) != state) return;

		//無通信60秒で破棄
		if (now - state.last_activity_nano >= no_communication_discard_ms * 1000000L) {
			remove_receiver(state.from, state.message_id);
			return;
		}

		//0x06送信後の無進展30秒で破棄
		if (state.resend_request_sent && now - state.last_progress_nano >= no_progress_discard_ms * 1000000L) {
			remove_receiver(state.from, state.message_id);
			return;
		}

		//0x07紛失対策: 最終パケットから2秒無通信なら0x07を受けたものとして判定する
		if (state.end_received == false && now - state.last_activity_nano >= end_loss_ms * 1000000L) {
			state.end_received = true;
			if (state.group_total == 0) {
				complete_receiver(state);
				return;
			}
			state.grace_deadline_nano = now;
		}

		//無進展時の欠け報告（スタール。RCK-4 1.1.0第6章項目5）
		if (stall_resend_request_ms > 0 && state.end_received == false
				&& now - state.last_progress_nano >= stall_resend_request_ms * 1000000L
				&& now - state.last_stall_request_nano >= stall_resend_request_ms * 1000000L) {
			state.last_stall_request_nano = now;
			send_missing_request(state);
			if (get_receiver(state.from, state.message_id) != state) return;
		}

		//並び替え猶予後の欠け判定
		if (state.grace_deadline_nano != 0 && now >= state.grace_deadline_nano) {
			state.grace_deadline_nano = 0;
			if (state.done_group_count == state.group_total) {
				complete_receiver(state);
				return;
			}
			send_missing_request(state);
		}

		//0x06再送（無進展2秒）
		if (state.resend_request_deadline_nano != 0 && now >= state.resend_request_deadline_nano) {
			send_missing_request(state);
		}
	}

	private void event_loop(Selector loop_selector, DatagramChannel loop_channel) {
		ByteBuffer buffer = ByteBuffer.allocate(65535);

		try {
			while (loop_worker_enable) {
				stat_loop_iterations++;
				long wait_ms;
				try {
					long nearest_deadline = nearest_deadline_nano();
					wait_ms = pacing_remains ? 0 : next_timer_wait_ms(nearest_deadline);
				} catch (RuntimeException ex) {
					ex.printStackTrace();
					System.err.println("[ RNTP ] deadline Error!");
					wait_ms = 0;
				}
				try {
					if (wait_ms < 0) {
						loop_selector.select(0);
					} else if (wait_ms == 0) {
						loop_selector.selectNow();
					} else {
						loop_selector.select(wait_ms);
					}
				} catch (IOException ex) {
					ex.printStackTrace();
					System.err.println("[ RNTP ] select() Error!");
					break;
				} catch (java.nio.channels.ClosedSelectorException ex) {
					break;
				}

				//送信要求を処理する
				process_send_request_queue();
				process_inject_queue();
				try {
					process_pacing();
				} catch (RuntimeException ex) {
					ex.printStackTrace();
					System.err.println("[ RNTP ] pacing Error!");
				}

				//受信があれば読んで振り分ける（読めるだけ全部読む）
				try {
					for (SelectionKey key : loop_selector.selectedKeys()) {
						if (key.isReadable() == false) continue;

						while (true) {
							buffer.clear();
							SocketAddress from;
							try {
								from = loop_channel.receive(buffer);
							} catch (IOException ex) {
								ex.printStackTrace();
								System.err.println("[ RNTP ] receive() Error!");
								break;
							}
							if (from == null) break;

							buffer.flip();
							process_packet(buffer, from);
						}
					}
					loop_selector.selectedKeys().clear();
				} catch (java.nio.channels.ClosedSelectorException ex) {
					break;
				}

				//期限が来たタイマーを処理する
				try {
					process_timers();
				} catch (RuntimeException ex) {
					ex.printStackTrace();
					System.err.println("[ RNTP ] timers Error!");
				}
			}
		} catch (Error ex) {
			//回復不能なエラーは表面化させ、in-flightを失敗にしてからループを終える
			ex.printStackTrace();
			System.err.println("[ RNTP ] event loop Error!");
		} finally {
			fail_all_inflight();
		}
	}
}
