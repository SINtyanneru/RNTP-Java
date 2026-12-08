package jp.rumi_room.rntp_java.Type;

import java.net.InetSocketAddress;

import jp.rumi_room.rntp_java.RNTP;

/**
 * 受信したメッセージ。ライブラリを使う側はこの型だけが見れる。
 */
public class RNTPMessage {
	private RNTP node;
	private final InetSocketAddress from;
	private final byte[] data;
	private final long message_id;
	private final long reply_to_id;

	public RNTPMessage(InetSocketAddress from, byte[] data, long message_id, long reply_to_id) {
		this.from = from;
		this.data = data;
		this.message_id = message_id;
		this.reply_to_id = reply_to_id;
	}

	//所属するノードを設定する（ライブラリ内部用）
	public void set_node(RNTP node) {
		this.node = node;
	}

	//送信元アドレス
	public InetSocketAddress get_from() {
		return from;
	}

	//メッセージ本文
	public byte[] get_data() {
		return data;
	}

	//このメッセージのID
	public long get_message_id() {
		return message_id;
	}

	//返信対象のメッセージID（返信でない場合は0）
	public long get_reply_to_id() {
		return reply_to_id;
	}

	/**
	 * 送信元へ返信する。このメッセージのIDがresponda IDに入る。
	 * 
	 * @param data 返信本文
	 */
	public void reply(byte[] data) {
		if (node == null) return;
		node.send_reply(from, data, message_id);
	}
}
