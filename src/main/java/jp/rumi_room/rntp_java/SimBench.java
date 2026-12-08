package jp.rumi_room.rntp_java;

import jp.rumi_room.rntp_java.Type.RNTPMessage;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

//模擬リンクベンチ: 100M経路（レート制限＋キュー上限＋尾落ち）をプロセス内で再現して測る
class SimBench {
	//模擬リンク（片方向）。ワイヤ上のバイト数でレート制限し、キューが溢れたら落とす
	static class SimLink {
		final ArrayBlockingQueue<byte[]> queue;
		final SimNode dest_node;
		final InetSocketAddress from_address;
		final double bytes_per_second;
		volatile boolean running = true;
		final AtomicLong offered_count = new AtomicLong(0);
		final AtomicLong dropped_count = new AtomicLong(0);
		final AtomicLong delivered_count = new AtomicLong(0);

		SimLink(SimNode dest_node, InetSocketAddress from_address, double mbit_per_second, int queue_capacity) {
			this.dest_node = dest_node;
			this.from_address = from_address;
			this.bytes_per_second = mbit_per_second * 1000000.0 / 8.0;
			this.queue = new ArrayBlockingQueue<byte[]>(queue_capacity);

			Thread thread = new Thread(new Runnable() {
				@Override
				public void run() {
					double tokens = 0;
					long last_nano = System.nanoTime();
					while (running) {
						try {
							byte[] packet = queue.poll(10, TimeUnit.MILLISECONDS);
							if (packet == null) {
								last_nano = System.nanoTime();
								continue;
							}
							//ワイヤ上の大きさ（Ethernet+IP+UDPのオーバーヘッド38バイト込み）でトークンを消費する
							int wire_size = packet.length + 38;
							while (true) {
								long now = System.nanoTime();
								tokens += bytes_per_second * (now - last_nano) / 1000000000.0;
								last_nano = now;
								if (tokens >= wire_size) {
									tokens -= wire_size;
									break;
								}
								Thread.sleep(0, 200000);
							}
							dest_node.inject_packet(packet, from_address);
							delivered_count.incrementAndGet();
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
			offered_count.incrementAndGet();
			if (queue.offer(data) == false) {
				dropped_count.incrementAndGet();
			}
		}
	}

	static class SimNode extends RNTP {
		SimLink link;

		SimNode(int port) throws Exception {
			super(port);
		}

		@Override
		void output_packet(byte[] data, SocketAddress dest) {
			if (link != null) {
				link.offer(data);
			}
		}
	}

	static void run(String[] args) throws Exception {
		int message_count = args.length >= 2 ? Integer.parseInt(args[1]) : 100;
		double mbit = args.length >= 3 ? Double.parseDouble(args[2]) : 100;
		int queue_capacity = args.length >= 4 ? Integer.parseInt(args[3]) : 200;
		boolean congestion = true;
		for (String arg : args) {
			if (arg.equals("nocongestion")) congestion = false;
		}

		InetSocketAddress address_a = new InetSocketAddress("127.0.0.1", 61001);
		InetSocketAddress address_b = new InetSocketAddress("127.0.0.1", 61002);

		SimNode node_a = new SimNode(61001);
		SimNode node_b = new SimNode(61002);
		SimLink link_ab = new SimLink(node_b, address_a, mbit, queue_capacity);
		SimLink link_ba = new SimLink(node_a, address_b, mbit, queue_capacity);
		node_a.link = link_ab;
		node_b.link = link_ba;

		node_a.set_congestion_control_enable(congestion);
		node_b.set_stall_resend_request_ms(1000);

		final CountDownLatch latch = new CountDownLatch(message_count);
		final AtomicInteger failure_count = new AtomicInteger(0);
		final AtomicLong received_bytes = new AtomicLong(0);
		node_b.set_message_listener(new RNTP.MessageListener() {
			@Override
			public void on_message(RNTPMessage message) {
				received_bytes.addAndGet(message.get_data().length);
			}
		});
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

		node_a.start();
		node_b.start();

		byte[] data = new byte[1024 * 1024];
		for (int i = 0; i < data.length; i++) {
			data[i] = (byte) (i * 31 + 7);
		}

		java.util.concurrent.Semaphore semaphore = new java.util.concurrent.Semaphore(48);
		//完了ごとにセマフォを戻すため、リスナーを差し替える
		node_a.set_send_listener(new RNTP.SendListener() {
			@Override
			public void on_send_success(long message_id) {
				semaphore.release();
				latch.countDown();
			}

			@Override
			public void on_send_failure(long message_id) {
				failure_count.incrementAndGet();
				semaphore.release();
				latch.countDown();
			}
		});

		long start_nano = System.nanoTime();
		for (int i = 0; i < message_count; i++) {
			semaphore.acquire();
			node_a.send(address_b, data);
		}
		boolean finished = latch.await(180, TimeUnit.SECONDS);
		long elapsed_ms = (System.nanoTime() - start_nano) / 1000000L;

		long total_bytes = (long) message_count * data.length;
		double mbps = elapsed_ms > 0 ? (double) total_bytes * 8 / elapsed_ms / 1000 : 0;
		System.out.println("sim bench: " + message_count + " messages x " + data.length + " bytes, link " + mbit + " Mbps, queue " + queue_capacity + ", congestion " + (congestion ? "on" : "off"));
		System.out.println("elapsed: " + elapsed_ms + " ms, finished: " + finished + ", failures: " + failure_count.get() + ", received: " + received_bytes.get() + " bytes");
		System.out.printf("throughput: %.0f Mbps (%.0f MB/s)%n", mbps, mbps / 8);
		System.out.println("link A->B: offered " + link_ab.offered_count.get() + ", dropped " + link_ab.dropped_count.get() + ", delivered " + link_ab.delivered_count.get());
		System.out.println("resend rounds: " + node_a.get_stat_resend_rounds() + ", decodes: " + node_b.get_stat_decodes());
		System.out.println("packet window: " + node_a.get_stat_packet_window() + " /10ms, congestion shrinks: " + node_a.get_stat_congestion_shrinks());

		link_ab.running = false;
		link_ba.running = false;
		node_a.stop();
		node_b.stop();
	}
}
