package com.ringoram;

/**
 * ブロック本文だけを保持する旧設計用のクラス。
 *
 * 現在の主要実装ではBlockがheader相当とdataを直接持つが、互換用に残している。
 */
public class BlockBody {
	private byte[] data;

	public BlockBody() {
		this.data = new byte[Configs.BLOCK_DATA_LEN];
	}

	public BlockBody(byte[] data) {
		this.data = data;
	}

	public byte[] getData() {
		return data;
	}

	public void setData(byte[] data) {
		this.data = data;
	}
}
