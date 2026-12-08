package jp.rumi_room.rntp_java;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.util.Arrays;
import java.util.concurrent.BlockingQueue;

public class RNTP {
	private final int PORT;
	private DatagramSocket udp;

	private Thread read_worker;
	private boolean read_worker_enable = true;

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
	public void start() throws SocketException {
		udp = new DatagramSocket(new InetSocketAddress(PORT));

		//UDP経由で読み取るワーカースレッド
		read_worker = new Thread(new Runnable() {
			@Override
			public void run() {
				byte[] buffer = new byte[65535];
				while (read_worker_enable) {
					DatagramPacket packet = new DatagramPacket(buffer, buffer.length);

					try {
						udp.receive(packet);
					} catch (IOException ex) {
						ex.printStackTrace();
						System.err.println("[ RNTP ] receive() Error!");
						continue;
					}

					byte[] received_data = Arrays.copyOfRange(packet.getData(), packet.getOffset(), packet.getOffset() + packet.getLength());
					if (received_data.length == 0) continue;

					int type = received_data[0] & 0xFF;
					switch (type) {
						//送信開始
						case 0x01: {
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
			}
		});

		read_worker.start();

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
		read_worker_enable = false;

		udp.close();
	}
}
