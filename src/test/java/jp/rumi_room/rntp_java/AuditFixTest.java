package jp.rumi_room.rntp_java;

import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import jp.rumi_room.rntp_java.Type.RNTPMessage;
import junit.framework.TestCase;

//2026-12-11監査（H-1/H-2/H-3/M-4）の修正に対する回帰テスト
public class AuditFixTest extends TestCase {
	//相手ノードへパケットを横流しするテスト用ノード
	private static class TestNode extends RNTP {
		TestNode peer;
		InetSocketAddress my_address;

		TestNode(int port) {
			super(port);
		}

		@Override
		void output_packet(byte[] data, SocketAddress dest) {
			if (peer == null) return;
			peer.inject_packet(data, my_address);
		}
	}

	private TestNode node_a;
	private TestNode node_b;
	private InetSocketAddress address_a;
	private InetSocketAddress address_b;

	private static int port_counter = 62000;

	@Override
	protected void setUp() throws Exception {
		address_a = new InetSocketAddress("127.0.0.1", 60001);
		address_b = new InetSocketAddress("127.0.0.1", 60002);

		port_counter += 2;
		node_a = new TestNode(port_counter);
		node_b = new TestNode(port_counter + 1);
		node_a.peer = node_b;
		node_a.my_address = address_a;
		node_b.peer = node_a;
		node_b.my_address = address_b;

		node_a.set_timer_ms(300, 50, 300, 300, 5000, 10000, 5000, 10000);
		node_b.set_timer_ms(300, 50, 300, 300, 5000, 10000, 5000, 10000);

		node_a.start();
		node_b.start();
	}

	@Override
	protected void tearDown() {
		node_a.stop();
		node_b.stop();
	}

	//M-4: セッター検証とGF256の0除算が例外になること
	public void test_setter_validation() {
		try {
			node_a.set_default_k(0);
			fail("k=0 must be rejected");
		} catch (IllegalArgumentException expected) {
		}
		try {
			node_a.set_default_k(300);
			fail("k=300 must be rejected");
		} catch (IllegalArgumentException expected) {
		}
		try {
			node_a.set_default_m(246);
			fail("k + m > 255 must be rejected");
		} catch (IllegalArgumentException expected) {
		}
		try {
			node_a.set_default_m(-1);
			fail("negative m must be rejected");
		} catch (IllegalArgumentException expected) {
		}
		node_a.set_default_k(10);
		node_a.set_default_m(3);

		try {
			GF256.inv(0);
			fail("inv(0) must throw");
		} catch (ArithmeticException expected) {
		}
		try {
			GF256.div(1, 0);
			fail("div by zero must throw");
		} catch (ArithmeticException expected) {
		}
		assertEquals(1, GF256.inv(1));
	}

	//H-2: 公開APIの引数検証と未起動時の即時例外
	public void test_send_argument_validation() {
		try {
			node_a.send(null, new byte[1]);
			fail("null dest must be rejected");
		} catch (NullPointerException expected) {
		}
		try {
			node_a.send(address_b, null);
			fail("null data must be rejected");
		} catch (NullPointerException expected) {
		}

		node_a.stop();
		try {
			node_a.send(address_b, new byte[1]);
			fail("send after stop must be rejected");
		} catch (IllegalStateException expected) {
		}
	}

	//H-3: stop→startで再起動でき、二重startは例外になること
	public void test_stop_start_restart() throws Exception {
		try {
			node_a.start();
			fail("double start must be rejected");
		} catch (IllegalStateException expected) {
		}

		node_a.stop();
		node_a.start();

		final CountDownLatch latch = new CountDownLatch(1);
		final RNTPMessage[] received = new RNTPMessage[1];
		node_b.set_message_listener(new RNTP.MessageListener() {
			@Override
			public void on_message(RNTPMessage message) {
				received[0] = message;
				latch.countDown();
			}
		});

		byte[] data = "after restart".getBytes(StandardCharsets.UTF_8);
		node_a.send(address_b, data);
		assertTrue(latch.await(5, TimeUnit.SECONDS));
		assertEquals("after restart", new String(received[0].get_data(), StandardCharsets.UTF_8));
	}

	//H-3: stop時にin-flightの送信が失敗として通知されること
	public void test_stop_fails_inflight() throws Exception {
		final CountDownLatch failure_latch = new CountDownLatch(1);
		node_a.set_send_listener(new RNTP.SendListener() {
			@Override
			public void on_send_success(long message_id) {
			}

			@Override
			public void on_send_failure(long message_id) {
				failure_latch.countDown();
			}
		});

		//相手が応答しない宛先へ送る（peerへの横流しを止める）
		node_a.peer = null;
		node_a.send(address_b, "inflight".getBytes(StandardCharsets.UTF_8));
		Thread.sleep(300);

		node_a.stop();
		assertTrue(failure_latch.await(5, TimeUnit.SECONDS));
	}

	//H-2: リスナー例外でイベントループが死なないこと
	public void test_listener_exception_keeps_loop() throws Exception {
		final CountDownLatch latch = new CountDownLatch(1);
		final RNTPMessage[] received = new RNTPMessage[1];
		final boolean[] first = new boolean[] { true };
		node_b.set_message_listener(new RNTP.MessageListener() {
			@Override
			public void on_message(RNTPMessage message) {
				if (first[0]) {
					first[0] = false;
					throw new RuntimeException("listener boom");
				}
				received[0] = message;
				latch.countDown();
			}
		});

		node_a.send(address_b, "first".getBytes(StandardCharsets.UTF_8));
		Thread.sleep(500);
		node_a.send(address_b, "second".getBytes(StandardCharsets.UTF_8));

		assertTrue(latch.await(5, TimeUnit.SECONDS));
		assertEquals("second", new String(received[0].get_data(), StandardCharsets.UTF_8));
	}

	//H-1: 小さな0x01でグループ配列を先行確保しないこと
	public void test_start_packet_lazy_group_allocation() throws Exception {
		InetSocketAddress fake_from = new InetSocketAddress("127.0.0.1", 60099);
		long message_id = 0x1122334455667788L;

		//k=1、m=254、16MiBの0x01（旧実装では約256MiB級の確保になる）
		ByteBuffer start_packet = ByteBuffer.allocate(28).order(ByteOrder.BIG_ENDIAN);
		start_packet.put((byte) 0x01);
		start_packet.put((byte) 0x01);
		start_packet.putLong(message_id);
		start_packet.putLong(0);
		start_packet.putLong(16L * 1024 * 1024);
		start_packet.put((byte) 1);
		start_packet.put((byte) 254);
		node_b.inject_packet(start_packet.array(), fake_from);

		//0x01受信時点ではグループを1つも確保していないこと
		assertEquals(0, wait_allocated_group(node_b, message_id, 0));

		//ブロックが1つ届いたらそのグループだけ確保されること
		ByteBuffer block_packet = ByteBuffer.allocate(77).order(ByteOrder.BIG_ENDIAN);
		block_packet.put((byte) 0x03);
		block_packet.putLong(message_id);
		block_packet.putInt(0);
		block_packet.put(new byte[64]);
		node_b.inject_packet(block_packet.array(), fake_from);

		assertEquals(1, wait_allocated_group(node_b, message_id, 1));

		//ノードが通常の送受信を続けられること
		final CountDownLatch latch = new CountDownLatch(1);
		node_b.set_message_listener(new RNTP.MessageListener() {
			@Override
			public void on_message(RNTPMessage message) {
				latch.countDown();
			}
		});
		node_a.send(address_b, "still alive".getBytes(StandardCharsets.UTF_8));
		assertTrue(latch.await(5, TimeUnit.SECONDS));
	}

	//確保済みグループ数が期待値になるまで待つ（受信状態の出現も待つ）
	private int wait_allocated_group(RNTP node, long message_id, int expected) throws Exception {
		long deadline = System.currentTimeMillis() + 5000;
		int count = -1;
		while (System.currentTimeMillis() < deadline) {
			try {
				count = count_allocated_group(node, message_id);
				if (count == expected) return count;
			} catch (AssertionError not_yet) {
				//受信状態がまだ作られていない
			}
			Thread.sleep(50);
		}
		return count;
	}

	//受信状態の確保済みグループ数を反射で数える
	private int count_allocated_group(RNTP node, long message_id) throws Exception {
		Field receiver_map_field = RNTP.class.getDeclaredField("receiver_map");
		receiver_map_field.setAccessible(true);
		HashMap<?, ?> receiver_map = (HashMap<?, ?>) receiver_map_field.get(node);
		for (Object per_source : receiver_map.values()) {
			HashMap<?, ?> per_source_map = (HashMap<?, ?>) per_source;
			Object state = per_source_map.get(message_id);
			if (state == null) continue;
			Field group_map_field = state.getClass().getDeclaredField("group_map");
			group_map_field.setAccessible(true);
			HashMap<?, ?> group_map = (HashMap<?, ?>) group_map_field.get(state);
			return group_map.size();
		}
		fail("receiver state not found");
		return -1;
	}
}
