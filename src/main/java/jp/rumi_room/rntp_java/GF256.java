package jp.rumi_room.rntp_java;

//GF(2^8)演算（原始多項式0x11d、生成元2）。RCK-4第4.1節。
class GF256 {
	private static final int[] EXP = new int[512];
	private static final int[] LOG = new int[256];

	static {
		int x = 1;
		for (int i = 0; i < 255; i++) {
			EXP[i] = x;
			LOG[x] = i;
			x <<= 1;
			if ((x & 0x100) != 0) x ^= 0x11d;
		}
		for (int i = 255; i < 512; i++) {
			EXP[i] = EXP[i - 255];
		}
	}

	static int mul(int a, int b) {
		if (a == 0 || b == 0) return 0;
		return EXP[LOG[a] + LOG[b]];
	}

	static int div(int a, int b) {
		if (a == 0) return 0;
		return EXP[LOG[a] - LOG[b] + 255];
	}

	static int inv(int a) {
		return EXP[255 - LOG[a]];
	}
}
