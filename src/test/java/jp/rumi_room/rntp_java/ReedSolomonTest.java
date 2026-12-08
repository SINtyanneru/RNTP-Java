package jp.rumi_room.rntp_java;

import junit.framework.TestCase;

//GF(2^8)とReed-Solomonの適合性テスト（RCK-4第11章）
public class ReedSolomonTest extends TestCase {
	private static byte[] hex_to_bytes(String hex) {
		String[] part_list = hex.trim().split("\\s+");
		byte[] data = new byte[part_list.length];
		for (int i = 0; i < part_list.length; i++) {
			data[i] = (byte) Integer.parseInt(part_list[i], 16);
		}
		return data;
	}

	private static byte[] generate_block(int i) {
		byte[] block = new byte[64];
		for (int j = 0; j < 64; j++) {
			block[j] = (byte) ((i * 37 + j * 17 + 11) % 256);
		}
		return block;
	}

	public void test_gf_reference() {
		//0x11dでは0x57×0x83=0x31（AESの0x11bでは0xc1になる罠）
		assertEquals(0x31, GF256.mul(0x57, 0x83));
		assertEquals(0x57, GF256.div(0x31, 0x83));
		assertEquals(1, GF256.mul(0x53, GF256.inv(0x53)));
	}

	public void test_vector1_encode() {
		int k = 10;
		int m = 3;
		byte[][] data_block_list = new byte[k][];
		for (int i = 0; i < k; i++) {
			data_block_list[i] = generate_block(i);
		}
		byte[][] parity_block_list = ReedSolomon.encode(data_block_list, k, m, 64);

		assertTrue(java.util.Arrays.equals(hex_to_bytes("7a 2b ea ac 37 ff 15 81 49 23 09 9f d6 f0 3a 8e db c7 4c 31 8e 30 c3 bd bc 75 dd d2 e4 17 a3 37 48 9a d1 88 aa 1d b5 bb ea a1 c9 e4 e9 8e 1a bc 6a fc 68 ac 2c b0 58 0e 3e b5 a6 ed 9a 37 91 96"), parity_block_list[0]));
		assertTrue(java.util.Arrays.equals(hex_to_bytes("dd f3 4d d1 58 4d 1b 34 fe fa 8f 7b 70 e9 1d 65 b9 0c b6 b6 b9 93 56 72 43 bb 18 bb 54 24 01 ea 56 d4 d1 57 77 00 14 2b 02 2c d0 d5 3b 38 8e ee 9e 90 30 99 94 62 51 ec 95 e4 b6 f0 85 b7 8a 7f"), parity_block_list[1]));
		assertTrue(java.util.Arrays.equals(hex_to_bytes("7d d7 23 3c 76 08 23 a8 b7 39 5f bd 85 e6 cc 4d f3 86 36 36 7b 8b 30 a2 bf f8 d8 94 80 68 4a d3 49 9f 3c 3b d8 90 d0 c5 7e 7f 2f 33 44 ee d4 79 bb 99 31 98 23 48 1b 14 f9 88 56 55 88 70 7e 70"), parity_block_list[2]));
	}

	public void test_vector2_decode() {
		int k = 10;
		int m = 3;
		byte[][] data_block_list = new byte[k][];
		for (int i = 0; i < k; i++) {
			data_block_list[i] = generate_block(i);
		}
		byte[][] parity_block_list = ReedSolomon.encode(data_block_list, k, m, 64);

		//データ2、5、9が欠落。残り7個のデータと3個のパリティから復元する
		byte[][] row_block_list = new byte[k][];
		int[] row_index_list = new int[k];
		boolean[] row_is_parity_list = new boolean[k];
		int row = 0;
		for (int i = 0; i < k; i++) {
			if (i == 2 || i == 5 || i == 9) continue;
			row_block_list[row] = data_block_list[i];
			row_index_list[row] = i;
			row_is_parity_list[row] = false;
			row++;
		}
		for (int r = 0; r < m; r++) {
			row_block_list[row] = parity_block_list[r];
			row_index_list[row] = r;
			row_is_parity_list[row] = true;
			row++;
		}

		byte[][] decoded = ReedSolomon.decode(row_block_list, row_index_list, row_is_parity_list, k, m, 64);
		assertNotNull(decoded);
		for (int i = 0; i < k; i++) {
			assertTrue(java.util.Arrays.equals(data_block_list[i], decoded[i]));
		}
	}

	public void test_vector3_tail_group() {
		int k = 10;
		int m = 3;
		byte[][] data_block_list = new byte[k][64];
		for (int i = 0; i < 4; i++) {
			data_block_list[i] = generate_block(i);
		}
		byte[][] parity_block_list = ReedSolomon.encode(data_block_list, k, m, 64);

		assertTrue(java.util.Arrays.equals(hex_to_bytes("0f 04 a0 50 cb c8 78 f0 92 a9 1d 94 66 d7 7f 1c 3b 41 6f de 14 66 9e 85 96 fc 09 73 1b 69 72 30 7e 8e e1 01 51 7b eb 81 c3 e8 b7 0e a5 64 5e 6d b1 00 3e 44 e7 d5 ef d4 d7 56 93 b0 a8 48 03 aa"), parity_block_list[0]));
		assertTrue(java.util.Arrays.equals(hex_to_bytes("e2 b9 54 72 cb aa 5f f5 0d 66 45 89 77 69 eb 59 e0 68 2a 83 ef 6b af 14 3f 79 d5 3f 34 6e 03 b0 31 16 db a7 3e 45 4e 26 20 e9 6b 7c 33 86 ea 8a 4f e7 ff 76 60 84 7c 39 b0 57 20 7b db 6f d0 ad"), parity_block_list[1]));
		assertTrue(java.util.Arrays.equals(hex_to_bytes("35 a2 f7 2a cb 8f f4 27 69 e6 9b 41 06 94 94 38 4b 0a ac c2 5e 07 18 97 0f 66 a8 0f 75 6b 07 56 e3 51 44 57 f6 e3 a8 f1 8f 55 38 7c 8a f8 69 ee b8 b9 d1 ff f2 6b ce 71 bc c5 95 83 19 96 d1 4e"), parity_block_list[2]));
	}

	public void test_vector4_reference() {
		byte[][] data_block_list = new byte[][] {
			hex_to_bytes("01 02 03 04"),
			hex_to_bytes("10 20 30 40"),
			hex_to_bytes("aa bb cc dd")
		};
		byte[][] parity_block_list = ReedSolomon.encode(data_block_list, 3, 2, 4);
		assertTrue(java.util.Arrays.equals(hex_to_bytes("d1 0d ac b9"), parity_block_list[0]));
		assertTrue(java.util.Arrays.equals(hex_to_bytes("de c2 25 ee"), parity_block_list[1]));
	}
}
