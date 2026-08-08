package com.ringoram;

/**
 * 実験全体で共有するORAM設定値。
 *
 * 木サイズ、bucket容量、ブロック長、サーバ保存先などをここで一元管理する。
 */
public class Configs {
	// thread fixed number
	public static int THREAD_FIXED = 4;

	// server host name and port
	public static String SERVER_HOSTNAME = "localhost";
	public static int SERVER_PORT = 12339;
	
	// .binの348次元floatを格納するため、348 * 4 = 1392 bytesにしている。
	public static int BLOCK_DATA_LEN = 1392;
	//the max real block count in the bucket
	public static int REAL_BLOCK_COUNT = 4;
	//the min dummy block count in the bucket
	public static int DUMMY_BLOCK_COUNT = 6;
	//total bucket count in the tree, must be full binary tree.
	//15 buckets means height=4 and leaf count=8.
	public static int BUCKET_COUNT = 15;
	
	//total block count in bucket
	public static int Z = REAL_BLOCK_COUNT + DUMMY_BLOCK_COUNT;
	//logical data block count used by the experiment
	public static int BLOCK_COUNT = 24;
	//tree height
	public static int HEIGHT = (int) (Math.log(BUCKET_COUNT)/Math.log(2) + 1);
	//total leaf count in the tree
	public static int LEAF_COUNT = (BUCKET_COUNT+1)/2;
	//leaf start index in tree node(root is 0)
	public static int LEAF_START = BUCKET_COUNT - LEAF_COUNT;
	
	//read_counter, meta_buf, valid_bits
	public static int METADATA_BYTES_LEN = 4+4*(Configs.REAL_BLOCK_COUNT + Configs.Z)+Configs.Z;
	
	// 何回アクセスしたら定期evictを行うか。4なら4アクセスごとにevictする。
	public static int SHUFFLE_RATE = 4;

	// LSHモードの遅延evict用設定。baselineは従来のSHUFFLE_RATE evictを使う。
	public static int DEFAULT_DELAYED_EVICT_COUNT = 5;
	public static int SOFT_STASH_LIMIT = 12;
	public static int HARD_STASH_LIMIT = 18;
	public static int MAX_SINGLE_EVICT_PER_ACCESS = 1;
	
	//request operation: read or write
	public enum OPERATION{ORAM_ACCESS_READ,ORAM_ACCESS_WRITE};
	
	//bucket store source
	public static String STORAGE_PATH = "/tmp/serverStorage/bucket_";
}
