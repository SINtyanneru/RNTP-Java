package jp.rumi_room.rntp_java;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.DatagramChannel;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.util.concurrent.ConcurrentLinkedQueue;

public class RNTP {
	private final int PORT;
	private DatagramChannel channel;
	private Selector selector;

	private Thread loop_worker;
	private volatile boolean loop_worker_enable = true;

	//送信待ちキュー（send/reply の類はここに積まれ、イベントループが送る）
	private final ConcurrentLinkedQueue<SendTask> send_queue = new ConcurrentLinkedQueue<SendTask>();

	//送信待ちの1件分
	private static class SendTask {
		final byte[] data;
		final SocketAddress dest;

		SendTask(byte[] data, SocketAddress dest) {
			this.data = data;
			this.dest = dest;
		}
	}

	/**
	 * RNTP
	 * 
	 * @param port ポート番号
	 */
	public RNTP(int port) {
		this.PORT = port;
	}

	/**
	 * RNTPを開始します
	 */
	public void start() throws IOException {
		//ノンブロッキングのUDPチャンネルを開いて待ち受ける（bind失敗はここで例外）
		channel = DatagramChannel.open();
		channel.configureBlocking(false);
		channel.bind(new InetSocketAddress(PORT));

		selector = Selector.open();
		channel.register(selector, SelectionKey.OP_READ);

		//イベントループ（受信・送信キュー・タイマーを1スレッドで回す）
		loop_worker = new Thread(new Runnable() {
			@Override
			public void run() {
				event_loop();
			}
		});

		loop_worker.start();

		Runtime.getRuntime().addShutdownHook(new Thread(new Runnable() {
			@Override
			public void run() {
				stop();
			}
		}));
	}

	/**
	 * RNTPを停止します
	 */
	public void stop() {
		loop_worker_enable = false;

		if (selector != null) {
			selector.wakeup();
		}
		try {
			if (channel != null) {
				channel.close();
			}
		} catch (IOException ex) {
			ex.printStackTrace();
			System.err.println("[ RNTP ] close() Error!");
		}
	}

	//送信キューに積む（イベントループ以外から呼んでよい）
	void send_raw(byte[] data, SocketAddress dest) {
		send_queue.add(new SendTask(data, dest));
		if (selector != null) {
			selector.wakeup();
		}
	}

	//一番近いタイマー期限までの待ち時間（ミリ秒）。期限が無ければ0（無期限待ち）
	private long next_timer_deadline_ms() {
		//TODO: 送信中・受信中の状態から期限を集めて一番近いものを返す
		return 0;
	}

	//期限が来たタイマーの処理
	private void process_timers() {
		//TODO: 再送・猶予・破棄などの期限処理
	}

	//送信キューに積まれたものを全部送る
	private void process_send_queue() {
		SendTask task;
		while ((task = send_queue.poll()) != null) {
			try {
				channel.send(ByteBuffer.wrap(task.data), task.dest);
			} catch (IOException ex) {
				ex.printStackTrace();
				System.err.println("[ RNTP ] send() Error!");
			}
		}
	}

	//受信したパケットを種別で振り分ける
	private void process_packet(byte[] received_data, SocketAddress from) {
		if (received_data.length == 0) return;

		int type = received_data[0] & 0xFF;
		switch (type) {
			//送信開始
			case 0x01: {
				if (received_data.length != 28) break;

				int version = received_data[1] & 0xFF;
				if (version == 0x01) break;

				long message_id = ByteBuffer.wrap(received_data, 2, 8).order(ByteOrder.BIG_ENDIAN).getLong();
				long reply_message_id = ByteBuffer.wrap(received_data, 10, 8).order(ByteOrder.BIG_ENDIAN).getLong();
				long size = ByteBuffer.wrap(received_data, 18, 8).order(ByteOrder.BIG_ENDIAN).getLong();
				int k_count = received_data[26] & 0xFF;
				int m_count = received_data[27] & 0xFF;

				
				break;
			}

			//受信準備完了
			case 0x02: {
				break;
			}

			//データ
			case 0x03: {
				break;
			}

			//パリティ
			case 0x04: {
				break;
			}

			//既読
			case 0x05: {
				break;
			}

			//再送要求
			case 0x06: {
				break;
			}

			//送信終了
			case 0x07: {
				break;
			}
		}
	}

	private void event_loop() {
		ByteBuffer buffer = ByteBuffer.allocate(65535);

		while (loop_worker_enable) {
			try {
				selector.select(next_timer_deadline_ms());
			} catch (IOException ex) {
				ex.printStackTrace();
				System.err.println("[ RNTP ] select() Error!");
				break;
			}

			//送信キューを先に流す
			process_send_queue();

			//受信があれば読んで振り分ける
			for (SelectionKey key : selector.selectedKeys()) {
				if (key.isReadable() == false) continue;

				buffer.clear();
				SocketAddress from;
				try {
					from = channel.receive(buffer);
				} catch (IOException ex) {
					ex.printStackTrace();
					System.err.println("[ RNTP ] receive() Error!");
					continue;
				}
				if (from == null) continue;

				buffer.flip();
				byte[] received_data = new byte[buffer.remaining()];
				buffer.get(received_data);

				process_packet(received_data, from);
			}
			selector.selectedKeys().clear();

			//期限が来たタイマーを処理する
			process_timers();
		}
	}
}
