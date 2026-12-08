package jp.rumi_room.rntp_java;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import jp.rumi_room.rntp_java.Type.RNTPMessage;
import junit.framework.TestCase;

//2ノード間の往復テスト。実UDPの代わりに注入フックでパケットを渡す。
public class LoopbackTest extends TestCase {
	//相手ノードへパケットを横流しするテスト用ノード
	private static class TestNode extends RNTP {
		TestNode peer;
		InetSocketAddress my_address;
		HashSet<Integer> drop_type_set = new HashSet<Integer>();
		int drop_block_count = 0;

		TestNode(int port) {
			super(port);
		}

		@Override
		void output_packet(byte[] data, SocketAddress dest) {
			int type = data[0] & 0xFF;
			if (drop_type_set.contains(type)) return;
			if ((type == 0x03 || type == 0x04) && drop_block_count > 0) {
				drop_block_count--;
				return;
			}
			peer.inject_packet(data, my_address);
		}
	}

	private TestNode node_a;
	private TestNode node_b;
	private InetSocketAddress address_a;
	private InetSocketAddress address_b;

	private static int port_counter = 61000;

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

		//タイマーを短くする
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

	public void test_send_and_receive() throws Exception {
		final CountDownLatch latch = new CountDownLatch(1);
		final RNTPMessage[] received = new RNTPMessage[1];
		node_b.set_message_listener(new RNTP.MessageListener() {
			@Override
			public void on_message(RNTPMessage message) {
				received[0] = message;
				latch.countDown();
			}
		});

		byte[] data = "hello rntp".getBytes(StandardCharsets.UTF_8);
		node_a.send(address_b, data);

		assertTrue(latch.await(5, TimeUnit.SECONDS));
		assertTrue(Arrays.equals(data, received[0].get_data()));
		assertEquals(address_a, received[0].get_from());
	}

	public void test_large_message() throws Exception {
		final CountDownLatch latch = new CountDownLatch(1);
		final RNTPMessage[] received = new RNTPMessage[1];
		node_b.set_message_listener(new RNTP.MessageListener() {
			@Override
			public void on_message(RNTPMessage message) {
				received[0] = message;
				latch.countDown();
			}
		});

		byte[] data = new byte[100000];
		for (int i = 0; i < data.length; i++) {
			data[i] = (byte) (i * 31 + 7);
		}
		node_a.send(address_b, data);

		assertTrue(latch.await(10, TimeUnit.SECONDS));
		assertTrue(Arrays.equals(data, received[0].get_data()));
	}

	public void test_empty_message() throws Exception {
		final CountDownLatch latch = new CountDownLatch(1);
		final RNTPMessage[] received = new RNTPMessage[1];
		node_b.set_message_listener(new RNTP.MessageListener() {
			@Override
			public void on_message(RNTPMessage message) {
				received[0] = message;
				latch.countDown();
			}
		});

		node_a.send(address_b, new byte[0]);

		assertTrue(latch.await(5, TimeUnit.SECONDS));
		assertEquals(0, received[0].get_data().length);
	}

	public void test_send_and_wait_reply() throws Exception {
		node_b.set_message_listener(new RNTP.MessageListener() {
			@Override
			public void on_message(RNTPMessage message) {
				String text = new String(message.get_data(), StandardCharsets.UTF_8);
				message.reply(("reply: " + text).getBytes(StandardCharsets.UTF_8));
			}
		});

		RNTPMessage reply = node_a.send_and_wait(address_b, "ping".getBytes(StandardCharsets.UTF_8), 5000);
		assertNotNull(reply);
		assertEquals("reply: ping", new String(reply.get_data(), StandardCharsets.UTF_8));
	}

	public void test_block_loss_recovery_by_parity() throws Exception {
		final CountDownLatch latch = new CountDownLatch(1);
		final RNTPMessage[] received = new RNTPMessage[1];
		node_b.set_message_listener(new RNTP.MessageListener() {
			@Override
			public void on_message(RNTPMessage message) {
				received[0] = message;
				latch.countDown();
			}
		});

		//最初の2ブロックを落とす（パリティで復元できる範囲）
		node_a.drop_block_count = 2;

		byte[] data = new byte[5000];
		for (int i = 0; i < data.length; i++) {
			data[i] = (byte) (i * 17 + 3);
		}
		node_a.send(address_b, data);

		assertTrue(latch.await(10, TimeUnit.SECONDS));
		assertTrue(Arrays.equals(data, received[0].get_data()));
	}

	public void test_end_loss_recovery() throws Exception {
		final CountDownLatch latch = new CountDownLatch(1);
		final RNTPMessage[] received = new RNTPMessage[1];
		node_b.set_message_listener(new RNTP.MessageListener() {
			@Override
			public void on_message(RNTPMessage message) {
				received[0] = message;
				latch.countDown();
			}
		});

		//0x07を全部落とす。パリティ復元で完了するか、0x07紛失対策で回復する
		node_a.drop_type_set.add(0x07);

		byte[] data = new byte[3000];
		for (int i = 0; i < data.length; i++) {
			data[i] = (byte) (i * 13 + 1);
		}
		node_a.send(address_b, data);

		assertTrue(latch.await(10, TimeUnit.SECONDS));
		assertTrue(Arrays.equals(data, received[0].get_data()));
	}

	public void test_resend_request_recovery() throws Exception {
		final CountDownLatch latch = new CountDownLatch(1);
		final RNTPMessage[] received = new RNTPMessage[1];
		node_b.set_message_listener(new RNTP.MessageListener() {
			@Override
			public void on_message(RNTPMessage message) {
				received[0] = message;
				latch.countDown();
			}
		});

		//最初の5ブロックを落とす（パリティだけでは復元できず0x06再送で回復する）
		node_a.drop_block_count = 5;

		byte[] data = new byte[640];
		for (int i = 0; i < data.length; i++) {
			data[i] = (byte) (i * 7 + 5);
		}
		node_a.send(address_b, data);

		assertTrue(latch.await(10, TimeUnit.SECONDS));
		assertTrue(Arrays.equals(data, received[0].get_data()));
	}

	public void test_oversize_rejected() throws Exception {
		node_b.set_max_message_size(100);

		final CountDownLatch latch = new CountDownLatch(1);
		node_a.set_send_listener(new RNTP.SendListener() {
			@Override
			public void on_send_success(long message_id) {
			}

			@Override
			public void on_send_failure(long message_id) {
				latch.countDown();
			}
		});

		node_a.send(address_b, new byte[200]);

		assertTrue(latch.await(10, TimeUnit.SECONDS));
	}

	public void test_congestion_control() throws Exception {
		node_a.set_congestion_control_enable(true);

		final int message_count = 6;
		final CountDownLatch latch = new CountDownLatch(message_count);
		final java.util.concurrent.ConcurrentHashMap<Integer, byte[]> received_map = new java.util.concurrent.ConcurrentHashMap<Integer, byte[]>();
		node_b.set_message_listener(new RNTP.MessageListener() {
			@Override
			public void on_message(RNTPMessage message) {
				received_map.put(message.get_data()[0] & 0xFF, message.get_data());
				latch.countDown();
			}
		});

		for (int i = 0; i < message_count; i++) {
			byte[] data = new byte[5000];
			data[0] = (byte) i;
			for (int j = 1; j < data.length; j++) {
				data[j] = (byte) (i * 40 + j);
			}
			node_a.send(address_b, data);
		}

		assertTrue(latch.await(15, TimeUnit.SECONDS));
		assertEquals(message_count, received_map.size());
		for (int i = 0; i < message_count; i++) {
			byte[] data = received_map.get(i);
			assertNotNull(data);
			assertEquals(5000, data.length);
			assertEquals((byte) (i * 40 + 100), data[100]);
		}
	}

	//ボトルネック経路（容量制限キュー＋レート制限、溢れたら落とす）を模擬するリンク
	private static class BottleneckLink {
		final java.util.concurrent.ArrayBlockingQueue<Object[]> queue = new java.util.concurrent.ArrayBlockingQueue<Object[]>(2000);
		final TestNode dest_node;
		final InetSocketAddress from_address;
		volatile boolean running = true;

		BottleneckLink(TestNode dest_node, InetSocketAddress from_address) {
			this.dest_node = dest_node;
			this.from_address = from_address;
			Thread thread = new Thread(new Runnable() {
				@Override
				public void run() {
					while (running) {
						try {
							Object[] item = queue.poll(100, TimeUnit.MILLISECONDS);
							if (item == null) continue;
							dest_node.inject_packet((byte[]) item[0], from_address);
							Thread.sleep(0, 33000); //約30kパケット/秒
						} catch (InterruptedException ex) {
							break;
						}
					}
				}
			});
			thread.setDaemon(true);
			thread.start();
		}

		void offer(byte[] data) {
			queue.offer(new Object[] { data }); //満杯なら落とす
		}
	}

	public void test_bottleneck_congestion() throws Exception {
		node_a.set_congestion_control_enable(true);
		node_b.set_stall_resend_request_ms(50);
		node_a.set_timer_ms(300, 50, 300, 300, 5000, 10000, 5000, 30000);
		node_b.set_timer_ms(300, 50, 300, 300, 5000, 10000, 5000, 30000);
		node_a.set_max_round_count(30);

		//A->B方向だけボトルネックにする（B->Aは直通のまま）
		final BottleneckLink link = new BottleneckLink(node_b, address_a);
		node_a.peer = new TestNode(61999) {
			@Override
			void inject_packet(byte[] data, SocketAddress from) {
				link.offer(data);
			}
		};

		final int message_count = 12;
		final CountDownLatch latch = new CountDownLatch(message_count);
		final java.util.concurrent.atomic.AtomicInteger failure_count = new java.util.concurrent.atomic.AtomicInteger(0);
		node_a.set_send_listener(new RNTP.SendListener() {
			@Override
			public void on_send_success(long message_id) {
				latch.countDown();
			}

			@Override
			public void on_send_failure(long message_id) {
				failure_count.incrementAndGet();
				latch.countDown();
			}
		});

		byte[] data = new byte[100 * 1024];
		for (int i = 0; i < data.length; i++) {
			data[i] = (byte) (i * 13 + 1);
		}
		for (int i = 0; i < message_count; i++) {
			node_a.send(address_b, data);
		}

		assertTrue(latch.await(60, TimeUnit.SECONDS));
		assertEquals(0, failure_count.get());
		link.running = false;
	}

	public void test_stall_recovery() throws Exception {
		node_b.set_stall_resend_request_ms(50);

		final CountDownLatch latch = new CountDownLatch(1);
		final RNTPMessage[] received = new RNTPMessage[1];
		node_b.set_message_listener(new RNTP.MessageListener() {
			@Override
			public void on_message(RNTPMessage message) {
				received[0] = message;
				latch.countDown();
			}
		});

		//0x07を全部落とし、先頭グループのブロックを5個落とす（パリティだけでは復元できない）
		node_a.drop_type_set.add(0x07);
		node_a.drop_block_count = 5;

		byte[] data = new byte[100 * 1024];
		for (int i = 0; i < data.length; i++) {
			data[i] = (byte) (i * 7 + 3);
		}

		node_a.send(address_b, data);

		assertTrue(latch.await(5, TimeUnit.SECONDS));
		assertTrue(Arrays.equals(data, received[0].get_data()));
		//全再送ではなく0x06の不足分再送で回復していること
		assertTrue(node_a.get_stat_resend_rounds() >= 1);
		long seq_total = ((100 * 1024 + 63) / 64 + 9) / 10 * 13;
		assertTrue(node_a.get_stat_sent_packets() < seq_total * 2);
	}

	public void test_unreachable_failure() throws Exception {
		final CountDownLatch latch = new CountDownLatch(1);
		node_a.set_send_listener(new RNTP.SendListener() {
			@Override
			public void on_send_success(long message_id) {
			}

			@Override
			public void on_send_failure(long message_id) {
				latch.countDown();
			}
		});

		//0x01を全部落とす（相手に届かない）
		node_a.drop_type_set.add(0x01);
		node_a.send(address_b, "lost".getBytes(StandardCharsets.UTF_8));

		assertTrue(latch.await(10, TimeUnit.SECONDS));
	}
}
