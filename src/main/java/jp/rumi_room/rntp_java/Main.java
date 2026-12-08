package jp.rumi_room.rntp_java;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import jp.rumi_room.rntp_java.Type.RNTPMessage;

public class Main {
	public static void main(String[] args) throws Exception {
		if (args.length >= 2 && args[0].equals("server")) {
			run_server(Integer.parseInt(args[1]));
		} else if (args.length >= 4 && args[0].equals("client")) {
			run_client(args);
		} else if (args.length >= 2 && args[0].equals("bench-rntp-server")) {
			run_bench_rntp_server(Integer.parseInt(args[1]));
		} else if (args.length >= 5 && args[0].equals("bench-rntp-client")) {
			run_bench_rntp_client(args);
		} else if (args.length >= 2 && args[0].equals("bench-tcp-server")) {
			run_bench_tcp_server(Integer.parseInt(args[1]));
		} else if (args.length >= 4 && args[0].equals("bench-tcp-client")) {
			run_bench_tcp_client(args);
		} else if (args.length >= 1 && args[0].equals("sim-bench")) {
			SimBench.run(args);
		} else if (args.length >= 5 && args[0].equals("loss-proxy")) {
			run_loss_proxy(args);
		} else {
			System.out.println("usage:");
			System.out.println("  server <port>");
			System.out.println("  client <my_port> <host> <port> [text]");
			System.out.println("  bench-rntp-server <port>");
			System.out.println("  bench-rntp-client <my_port> <host> <port> <message_count> [message_size_kib]");
			System.out.println("  bench-tcp-server <port>");
			System.out.println("  bench-tcp-client <host> <port> <message_count> [message_size_kib]");
			System.out.println("  loss-proxy <listen_port> <dest_host> <dest_port> <loss_percent>");
			System.out.println("  sim-bench [message_count] [mbit] [queue] [nocongestion]");
		}
	}

	private static void run_server(int port) throws Exception {
		RNTP rntp = new RNTP(port);
		rntp.set_message_listener(new RNTP.MessageListener() {
			@Override
			public void on_message(RNTPMessage message) {
				String text = new String(message.get_data(), StandardCharsets.UTF_8);
				System.out.println("[SERVER] <- [" + message.get_from() + "]: " + text);

				message.reply(("pong [" + text + "]").getBytes(StandardCharsets.UTF_8));
			}
		});
		rntp.start();
		System.out.println("RNTP server listen " + port);
		Thread.sleep(Long.MAX_VALUE);
	}

	private static void run_client(String[] args) throws Exception {
		int my_port = Integer.parseInt(args[1]);
		String host = args[2];
		int port = Integer.parseInt(args[3]);
		String text = args.length >= 5 ? args[4] : "hello rntp";

		RNTP rntp = new RNTP(my_port);
		rntp.start();

		RNTPMessage reply = rntp.send_and_wait(new InetSocketAddress(host, port), text.getBytes(StandardCharsets.UTF_8), 10000);
		if (reply == null) {
			System.out.println("no reply (timeout or send failure)");
		} else {
			System.out.println("reply: " + new String(reply.get_data(), StandardCharsets.UTF_8));
		}
		rntp.stop();
	}

	//RNTPベンチサーバー: 受信バイト数を数えて1秒ごとに表示する
	private static void run_bench_rntp_server(int port) throws Exception {
		final AtomicLong received_bytes = new AtomicLong(0);
		final AtomicInteger received_count = new AtomicInteger(0);

		RNTP rntp = new RNTP(port);
		rntp.set_stall_resend_request_ms(1000);
		rntp.set_message_listener(new RNTP.MessageListener() {
			@Override
			public void on_message(RNTPMessage message) {
				received_bytes.addAndGet(message.get_data().length);
				received_count.incrementAndGet();
			}
		});
		rntp.start();
		System.out.println("RNTP bench server listen " + port);

		long last_bytes = 0;
		while (true) {
			Thread.sleep(1000);
			long bytes = received_bytes.get();
			if (bytes != last_bytes) {
				System.out.println("received: " + received_count.get() + " messages, " + bytes + " bytes (+" + (bytes - last_bytes) + " B/s), packets: " + rntp.get_stat_received_packets() + ", decodes: " + rntp.get_stat_decodes() + ", loop: " + rntp.get_stat_loop_iterations());
				last_bytes = bytes;
			}
		}
	}

	//RNTPベンチクライアント: N通送って全部の既読が返るまでの時間を測る
	private static void run_bench_rntp_client(String[] args) throws Exception {
		int my_port = Integer.parseInt(args[1]);
		String host = args[2];
		int port = Integer.parseInt(args[3]);
		int message_count = Integer.parseInt(args[4]);
		int message_size = 1024 * 1024;
		boolean congestion = false;
		for (int i = 5; i < args.length; i++) {
			if (args[i].equals("congestion")) {
				congestion = true;
			} else {
				message_size = Integer.parseInt(args[i]) * 1024;
			}
		}

		final CountDownLatch latch = new CountDownLatch(message_count);
		final AtomicInteger failure_count = new AtomicInteger(0);
		final java.util.concurrent.Semaphore concurrency_semaphore = new java.util.concurrent.Semaphore(48);

		RNTP rntp = new RNTP(my_port);
		rntp.set_congestion_control_enable(congestion);
		System.out.println("congestion control: " + (congestion ? "on" : "off"));
		rntp.set_send_listener(new RNTP.SendListener() {
			@Override
			public void on_send_success(long message_id) {
				concurrency_semaphore.release();
				latch.countDown();
			}

			@Override
			public void on_send_failure(long message_id) {
				failure_count.incrementAndGet();
				concurrency_semaphore.release();
				latch.countDown();
			}
		});
		rntp.start();

		byte[] data = new byte[message_size];
		for (int i = 0; i < data.length; i++) {
			data[i] = (byte) (i * 31 + 7);
		}

		InetSocketAddress dest = new InetSocketAddress(host, port);
		long start = System.nanoTime();
		for (int i = 0; i < message_count; i++) {
			concurrency_semaphore.acquire();
			rntp.send(dest, data);
		}
		boolean finished = latch.await(120, TimeUnit.SECONDS);
		long elapsed_ms = (System.nanoTime() - start) / 1000000L;

		long total_bytes = (long) message_size * message_count;
		System.out.println("RNTP bench: " + message_count + " messages x " + message_size + " bytes = " + total_bytes + " bytes");
		System.out.println("elapsed: " + elapsed_ms + " ms, finished: " + finished + ", failures: " + failure_count.get());
		if (elapsed_ms > 0) {
			System.out.println("throughput: " + (total_bytes * 8 / elapsed_ms / 1000) + " Mbps (" + (total_bytes / elapsed_ms / 1000) + " MB/s)");
		}
		System.out.println("sent packets: " + rntp.get_stat_sent_packets() + ", resend rounds: " + rntp.get_stat_resend_rounds());
		if (congestion) {
			System.out.println("packet window: " + rntp.get_stat_packet_window() + " /10ms, congestion shrinks: " + rntp.get_stat_congestion_shrinks());
		}
		rntp.stop();
	}

	//TCPベンチサーバー: 受け取ったバイト数を数えて最後に返す
	private static void run_bench_tcp_server(int port) throws Exception {
		ServerSocket server = new ServerSocket(port);
		System.out.println("TCP bench server listen " + port);
		while (true) {
			Socket socket = server.accept();
			Thread thread = new Thread(new Runnable() {
				@Override
				public void run() {
					try {
						InputStream input = socket.getInputStream();
						byte[] buffer = new byte[65536];
						long total = 0;
						int read;
						while ((read = input.read(buffer)) != -1) {
							total += read;
						}
						DataOutputStream output = new DataOutputStream(socket.getOutputStream());
						output.writeLong(total);
						output.flush();
						System.out.println("TCP received: " + total + " bytes");
						socket.close();
					} catch (IOException ex) {
						ex.printStackTrace();
					}
				}
			});
			thread.start();
		}
	}

	//TCPベンチクライアント: 同じ総量を流して時間を測る
	private static void run_bench_tcp_client(String[] args) throws Exception {
		String host = args[1];
		int port = Integer.parseInt(args[2]);
		int message_count = Integer.parseInt(args[3]);
		int message_size = (args.length >= 5 ? Integer.parseInt(args[4]) : 1024) * 1024;
		long total_bytes = (long) message_size * message_count;

		Socket socket = new Socket(host, port);
		OutputStream output = socket.getOutputStream();
		byte[] data = new byte[message_size];
		for (int i = 0; i < data.length; i++) {
			data[i] = (byte) (i * 31 + 7);
		}

		long start = System.nanoTime();
		for (int i = 0; i < message_count; i++) {
			output.write(data);
		}
		output.flush();
		socket.shutdownOutput();

		DataInputStream input = new DataInputStream(socket.getInputStream());
		long received = input.readLong();
		long elapsed_ms = (System.nanoTime() - start) / 1000000L;
		socket.close();

		System.out.println("TCP bench: " + total_bytes + " bytes sent, server received " + received + " bytes");
		System.out.println("elapsed: " + elapsed_ms + " ms");
		if (elapsed_ms > 0) {
			System.out.println("throughput: " + (total_bytes * 8 / elapsed_ms / 1000) + " Mbps (" + (total_bytes / elapsed_ms / 1000) + " MB/s)");
		}
	}

	//欠損プロキシ: UDPを中継しながら指定%のパケットを意図的に落とす
	private static void run_loss_proxy(String[] args) throws Exception {
		int listen_port = Integer.parseInt(args[1]);
		String dest_host = args[2];
		int dest_port = Integer.parseInt(args[3]);
		final double loss_percent = Double.parseDouble(args[4]);

		final DatagramSocket listen_socket = new DatagramSocket(listen_port);
		final DatagramSocket upstream_socket = new DatagramSocket();
		final InetSocketAddress dest = new InetSocketAddress(dest_host, dest_port);
		final SocketAddress[] client_address = new SocketAddress[1];
		final Random random = new Random();
		final AtomicLong forwarded_count = new AtomicLong(0);
		final AtomicLong dropped_count = new AtomicLong(0);

		System.out.println("loss proxy: :" + listen_port + " -> " + dest_host + ":" + dest_port + ", loss " + loss_percent + "%");

		//クライアント -> サーバー
		Thread forward_thread = new Thread(new Runnable() {
			@Override
			public void run() {
				byte[] buffer = new byte[65535];
				while (true) {
					try {
						DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
						listen_socket.receive(packet);
						client_address[0] = packet.getSocketAddress();
						if (random.nextDouble() * 100 < loss_percent) {
							dropped_count.incrementAndGet();
							continue;
						}
						forwarded_count.incrementAndGet();
						upstream_socket.send(new DatagramPacket(packet.getData(), packet.getLength(), dest));
					} catch (IOException ex) {
						ex.printStackTrace();
					}
				}
			}
		});
		forward_thread.start();

		//サーバー -> クライアント
		Thread backward_thread = new Thread(new Runnable() {
			@Override
			public void run() {
				byte[] buffer = new byte[65535];
				while (true) {
					try {
						DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
						upstream_socket.receive(packet);
						if (client_address[0] == null) continue;
						if (random.nextDouble() * 100 < loss_percent) {
							dropped_count.incrementAndGet();
							continue;
						}
						forwarded_count.incrementAndGet();
						listen_socket.send(new DatagramPacket(packet.getData(), packet.getLength(), client_address[0]));
					} catch (IOException ex) {
						ex.printStackTrace();
					}
				}
			}
		});
		backward_thread.start();

		while (true) {
			Thread.sleep(5000);
			System.out.println("forwarded: " + forwarded_count.get() + ", dropped: " + dropped_count.get());
		}
	}
}
