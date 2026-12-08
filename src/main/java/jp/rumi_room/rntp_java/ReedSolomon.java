package jp.rumi_room.rntp_java;

//Reed-Solomon符号（系統符号、Cauchy行列）。RCK-4第4.1節。
class ReedSolomon {
	//Cauchy行列の要素 C[r][i] = 1 / (r XOR (m+i))
	static int cauchy(int r, int i, int m) {
		return GF256.inv(r ^ (m + i));
	}

	//パリティ生成。data_block_listはk個（末尾グループはゼロ埋め済み）、戻り値はm個のパリティブロック
	static byte[][] encode(byte[][] data_block_list, int k, int m, int block_size) {
		byte[][] parity_block_list = new byte[m][block_size];
		for (int r = 0; r < m; r++) {
			for (int i = 0; i < k; i++) {
				int coef = cauchy(r, i, m);
				if (coef == 0) continue;
				for (int j = 0; j < block_size; j++) {
					parity_block_list[r][j] ^= (byte) GF256.mul(coef, data_block_list[i][j] & 0xFF);
				}
			}
		}
		return parity_block_list;
	}

	//復号。row_block_list/row_index_listは集めたk行分（データ行は単位行列の行i、パリティ行はCの行r）。
	//row_is_parity_listがtrueの行はパリティ行で、row_index_listはr。falseはデータ行でi。
	//戻り値は復元したk個のデータブロック。復元できない場合はnull。
	static byte[][] decode(byte[][] row_block_list, int[] row_index_list, boolean[] row_is_parity_list, int k, int m, int block_size) {
		//k×k行列を作る
		int[][] matrix = new int[k][k];
		for (int row = 0; row < k; row++) {
			if (row_is_parity_list[row]) {
				for (int col = 0; col < k; col++) {
					matrix[row][col] = cauchy(row_index_list[row], col, m);
				}
			} else {
				matrix[row][row_index_list[row]] = 1;
			}
		}

		//逆行列をGauss-Jordan法で求める
		int[][] inverse = invert(matrix, k);
		if (inverse == null) return null;

		byte[][] data_block_list = new byte[k][block_size];
		for (int i = 0; i < k; i++) {
			for (int row = 0; row < k; row++) {
				int coef = inverse[i][row];
				if (coef == 0) continue;
				for (int j = 0; j < block_size; j++) {
					data_block_list[i][j] ^= (byte) GF256.mul(coef, row_block_list[row][j] & 0xFF);
				}
			}
		}
		return data_block_list;
	}

	private static int[][] invert(int[][] matrix, int n) {
		int[][] aug = new int[n][n * 2];
		for (int i = 0; i < n; i++) {
			for (int j = 0; j < n; j++) {
				aug[i][j] = matrix[i][j];
			}
			aug[i][n + i] = 1;
		}

		for (int col = 0; col < n; col++) {
			//ピボットを探す
			int pivot = -1;
			for (int row = col; row < n; row++) {
				if (aug[row][col] != 0) {
					pivot = row;
					break;
				}
			}
			if (pivot == -1) return null;

			if (pivot != col) {
				int[] tmp = aug[col];
				aug[col] = aug[pivot];
				aug[pivot] = tmp;
			}

			//ピボット行を正規化する
			int pivot_value = aug[col][col];
			if (pivot_value != 1) {
				int inv = GF256.inv(pivot_value);
				for (int j = 0; j < n * 2; j++) {
					aug[col][j] = GF256.mul(aug[col][j], inv);
				}
			}

			//他の行から消去する
			for (int row = 0; row < n; row++) {
				if (row == col) continue;
				int factor = aug[row][col];
				if (factor == 0) continue;
				for (int j = 0; j < n * 2; j++) {
					aug[row][j] ^= GF256.mul(factor, aug[col][j]);
				}
			}
		}

		int[][] inverse = new int[n][n];
		for (int i = 0; i < n; i++) {
			for (int j = 0; j < n; j++) {
				inverse[i][j] = aug[i][n + j];
			}
		}
		return inverse;
	}
}
