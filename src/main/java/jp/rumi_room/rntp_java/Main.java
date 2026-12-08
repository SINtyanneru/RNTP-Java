package jp.rumi_room.rntp_java;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

import jp.rumi_room.rntp_java.Type.RNTPMessage;

public class Main {
	public static void main(String[] args) throws Exception {
		if (args.length >= 2 && args[0].equals("server")) {
			//サーバー: 受け取ったメッセージに「reply: 」を付けて返す
			int port = Integer.parseInt(args[1]);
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
		} else if (args.length >= 4 && args[0].equals("client")) {
			//クライアント: 送って返信を待つ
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
		} else {
			System.out.println("usage:");
			System.out.println("  server <port>");
			System.out.println("  client <my_port> <host> <port> [text]");
		}
	}
}
