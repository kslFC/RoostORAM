// package com.client;

// import java.io.IOException;
// import java.net.InetSocketAddress;
// import java.nio.ByteBuffer;
// import java.nio.channels.AsynchronousChannelGroup;
// import java.nio.channels.AsynchronousSocketChannel;
// import java.util.Arrays;
// import java.util.concurrent.ExecutionException;
// import java.util.concurrent.Executors;
// import java.util.concurrent.Future;
// import java.util.Random;

// import com.google.common.primitives.Bytes;
// import com.google.common.primitives.Ints;
// import com.ringoram.*;
// import com.ringoram.Configs.OPERATION;

// public class Client implements ClientInterface {

// 	private static int requestID = 0;

// 	protected InetSocketAddress serverAddress;
// 	protected AsynchronousChannelGroup mThreadGroup;
// 	protected AsynchronousSocketChannel mChannel;

// 	private int evict_count;
// 	private int evict_g;
// 	private int[] position_map;

// 	Stash stash;
// 	ByteSerialize seria;
// 	MathUtility math;

// 	@SuppressWarnings("rawtypes")
// 	public Client() {
// 		this.evict_count = 0;
// 		this.evict_g = 0;
// 		this.position_map = new int[Configs.BLOCK_COUNT];
// 		this.stash = new Stash();
// 		this.seria = new ByteSerialize();
// 		this.math = new MathUtility();
// 		// when initializing, assign all block a random path id
// 		for (int i = 0; i < Configs.BLOCK_COUNT; i++) {
// 			this.position_map[i] = math.getRandomLeaf() + Configs.LEAF_START;
// 		}
// 		// connect to server
// 		try {
// 			serverAddress = new InetSocketAddress(Configs.SERVER_HOSTNAME, Configs.SERVER_PORT);
// 			mThreadGroup = AsynchronousChannelGroup.withFixedThreadPool(Configs.THREAD_FIXED,
// 					Executors.defaultThreadFactory());
// 			mChannel = AsynchronousSocketChannel.open(mThreadGroup);
// 			Future connection = mChannel.connect(serverAddress);
// 			connection.get();
// 			System.out.println("client connect to server successful!!");
// 		} catch (Exception e) {
// 			e.printStackTrace();
// 		}
// 	}

// 	public void initServer() {
// 		ByteBuffer header = MessageUtility.createMessageHeaderBuffer(MessageUtility.ORAM_INIT, 0);
// 		byte[] responseBytes = sendAndGetMessage(header, MessageUtility.ORAM_INIT);
// 		System.out.println("client INIT server successful!" + responseBytes[0]);
// 		responseBytes = null;
// 	}

// 	/*
// 	 * for closing ThreadExecutor
// 	 *
// 	 */
// 	public void close() {
// 		// TODO Auto-generated method stub
// 		try {
// 			mChannel.close();
// 			mThreadGroup.shutdown();
// 		} catch (Exception e) {
// 			// TODO Auto-generated catch block
// 			e.printStackTrace();
// 		}
// 	}

// 	/*
// 	 * core operation in ring oram
// 	 *
// 	 * @param blockIndex: block unique index
// 	 *
// 	 * @param op: request operation, read or write
// 	 *
// 	 * @param newdata: when operation is write, newdata is the data that you want to
// 	 * write
// 	 */
// 	public byte[] oblivious_access(int blockIndex, OPERATION op, byte[] newdata) {
// 		requestID++;
// 		Block block = null;
// 		// System.out.println("Process request "+requestID);

// 		byte[] readData = null;// return data

// 		// get leaf id and update a new random leaf id
// 		int position = position_map[blockIndex];
// 		int position_new = math.getRandomLeaf() + Configs.LEAF_START;
// 		position_map[blockIndex] = position_new;
// 		block = stash.find_by_blockIndex(blockIndex);
// 		if (block == null) {
// 			// read block from server, and insert into the stash
// 			read_path(position, blockIndex);
// 			// find block from the stash
// 			block = stash.find_by_blockIndex(blockIndex);
// 			// System.out.println("read from the server " + blockIndex + " block");
// 		} else {
// 			// System.out.println("stash hits! : " + blockIndex);
// 		}

// 		if (op == OPERATION.ORAM_ACCESS_WRITE) {
// 			if (block == null) {// not in the stash
// 				// System.out.println("when write, can't find block in the stash");
// 				// new block and add it to the stash
// 				block = new Block(blockIndex, position_new, newdata);
// 				stash.add(block);
// 			} else {// find in the stash, update stash block
// 				block.setData(newdata);
// 				block.setLeaf_id(position_new);
// 				/*
// 				 * if(stash.find_by_address(blockIndex)==block)
// 				 * System.out.println("find block in stash and update successful!");
// 				 * else
// 				 * System.out.println("find block in the stash and update fail!");
// 				 */
// 			}
// 			readData = block.getData();
// 		}
// 		if (op == OPERATION.ORAM_ACCESS_READ) {
// 			if (block != null) {// find block in the stash or servere
// 				// System.out.println("when read block "+blockIndex+" find block in the
// 				// stash.");
// 				readData = block.getData();
// 			}
// 		}

// 		evict_count = (evict_count + 1) % Configs.SHUFFLE_RATE;
// 		// evict count reaches shuffle rate, evict path
// 		if (evict_count == 0) {
// 			evict_path(math.gen_reverse_lexicographic(evict_g, Configs.BUCKET_COUNT, Configs.HEIGHT));
// 			evict_g = (evict_g + 1) % Configs.LEAF_COUNT;
// 		}

// 		// early re-shuffle current path
// 		BucketMetadata[] meta_list = get_metadata(position);
// 		early_reshuffle(position, meta_list);

// 		return readData;
// 	}

// 	@Override
// 	public void read_path(int pathID, int blockIndex) {
// 		// TODO Auto-generated method stub
// 		// get meta data of the buckets in the path
// 		BucketMetadata[] meta_list = get_metadata(pathID);
// 		// read proper block in the path
// 		read_block(pathID, blockIndex, meta_list);

// 	}

// 	public BucketMetadata[] get_metadata(int pathID) {
// 		byte[] pos = Ints.toByteArray(pathID);
// 		byte[] header = MessageUtility.createMessageHeaderBytes(MessageUtility.ORAM_GETMETA, pos.length);
// 		ByteBuffer requestBuffer = ByteBuffer.wrap(Bytes.concat(header, pos));
// 		byte[] responseBytes = sendAndGetMessage(requestBuffer, MessageUtility.ORAM_GETMETA);

// 		// full binary tree, so the meta data count is tree height
// 		BucketMetadata[] meta_list = new BucketMetadata[Configs.HEIGHT];
// 		int startIndex = 0;
// 		int index = 0;
// 		// recover meta data from the responseBytes
// 		for (int pos_run = pathID; pos_run >= 0; pos_run = (pos_run - 1) >> 1) {
// 			byte[] meta_bytes = Arrays.copyOfRange(responseBytes, startIndex, startIndex + Configs.METADATA_BYTES_LEN);
// 			meta_list[index] = seria.metadataFromSerialize(meta_bytes);
// 			startIndex += Configs.METADATA_BYTES_LEN;
// 			index++;

// 			if (pos_run == 0)
// 				break;
// 		}
// 		responseBytes = null;
// 		return meta_list;
// 	}

// 	public void read_block(int pathID, int blockIndex, BucketMetadata[] meta_list) {

// 		boolean found = false;// record if the block is in the path
// 		// offset in the bucket data of the block that will be read from the server
// 		int[] read_offset = new int[Configs.HEIGHT];

// 		for (int i = 0, pos_run = pathID; pos_run >= 0; pos_run = (pos_run - 1) >> 1, i++) {
// 			if (found) {// if found the block, then read a dummy block
// 				read_offset[i] = math.get_random_dummy(meta_list[i].getValid_bits(), meta_list[i].get_offset());
// 			} else {// not found the block
// 				for (int j = 0; j < Configs.REAL_BLOCK_COUNT; j++) {
// 					int offset = meta_list[i].get_offset()[j];
// 					if ((meta_list[i].get_block_index()[j] == blockIndex) &&
// 							(meta_list[i].getValid_bits()[offset] == 1)) {// block is in this bucket
// 						read_offset[i] = offset;
// 						found = true;
// 					}
// 					if (found)
// 						break;
// 				}
// 				if (!found) {// block is not in this bucket
// 					read_offset[i] = math.get_random_dummy(meta_list[i].getValid_bits(), meta_list[i].get_offset());
// 				}
// 			}
// 			if (pos_run == 0)
// 				break;
// 		}

// 		// transform offset from int array to byte array
// 		byte[][] read_offset_2d_bytes = new byte[Configs.HEIGHT][];
// 		for (int i = 0; i < Configs.HEIGHT; i++) {
// 			read_offset_2d_bytes[i] = Ints.toByteArray(read_offset[i]);
// 		}
// 		byte[] read_offset_bytes = read_offset_2d_bytes[0];
// 		for (int i = 1; i < Configs.HEIGHT; i++) {
// 			read_offset_bytes = Bytes.concat(read_offset_bytes, read_offset_2d_bytes[i]);
// 		}
// 		// send massage to server
// 		byte[] pos_bytes = Ints.toByteArray(pathID);
// 		byte[] requestBytes = Bytes.concat(pos_bytes, read_offset_bytes);
// 		byte[] header = MessageUtility.createMessageHeaderBytes(MessageUtility.ORAM_READBLOCK, requestBytes.length);
// 		ByteBuffer requestBuffer = ByteBuffer.wrap(Bytes.concat(header, requestBytes));
// 		byte[] responseBytes = sendAndGetMessage(requestBuffer, MessageUtility.ORAM_READBLOCK);
// 		if (found) {// add to stash
// 			Block blk = new Block(blockIndex, pathID, responseBytes);
// 			stash.add(blk);
// 		}
// 	}

// 	@Override
// 	public void evict_path(int pathID) {
// 		// read path from server
// 		for (int pos_run = pathID; pos_run >= 0; pos_run = (pos_run - 1) >> 1) {
// 			read_bucket(pos_run);
// 			if (pos_run == 0)
// 				break;
// 		}
// 		// write path to server
// 		for (int pos_run = pathID; pos_run >= 0; pos_run = (pos_run - 1) >> 1) {
// 			write_bucket(pos_run);
// 			if (pos_run == 0)
// 				break;
// 		}
// 	}

// 	public void read_bucket(int bucket_id) {
// 		// send request to server
// 		byte[] bucket_id_bytes = Ints.toByteArray(bucket_id);
// 		byte[] header = MessageUtility.createMessageHeaderBytes(
// 				MessageUtility.ORAM_READBUCKET, bucket_id_bytes.length);
// 		ByteBuffer requestBuffer = ByteBuffer.wrap(Bytes.concat(header, bucket_id_bytes));
// 		byte[] responseBytes = sendAndGetMessage(requestBuffer, MessageUtility.ORAM_READBUCKET);

// 		// recover bucket from responseBytes
// 		Bucket bucket = seria.bucketFromSerialize(responseBytes);
// 		BucketMetadata meta = bucket.getBucket_meta();
// 		int[] block_index = meta.get_block_index();
// 		int[] offset = meta.get_offset();
// 		byte[] valid_bits = meta.getValid_bits();
// 		for (int i = 0; i < Configs.REAL_BLOCK_COUNT; i++) {
// 			// real block and not been accessed before, add to the stash
// 			if ((block_index[i] >= 0) && (valid_bits[offset[i]] == (byte) 1)) {
// 				byte[] block_data = bucket.getBlock(offset[i]);
// 				stash.add(new Block(block_index[i], position_map[block_index[i]], block_data));
// 			}
// 		}
// 	}

// 	public void write_bucket(int bucket_id) {
// 		BucketMetadata meta = new BucketMetadata();
// 		Block[] block_list = new Block[Configs.REAL_BLOCK_COUNT];

// 		// get the proper block that can place in the bucket to the block_list,
// 		// count record the real block count
// 		int count = stash.remove_by_bucket(bucket_id, Configs.REAL_BLOCK_COUNT, block_list);

// 		// shuffle the block data offset in bucket data
// 		meta.set_offset(math.get_random_permutation(Configs.Z));
// 		int[] offset = meta.get_offset();
// 		byte[] bucket_data = new byte[Configs.Z * Configs.BLOCK_DATA_LEN];
// 		for (int i = 0; i < count; i++) {
// 			int offset_i = offset[i] * Configs.BLOCK_DATA_LEN;
// 			byte[] block_data = block_list[i].getData();
// 			for (int j = 0; j < Configs.BLOCK_DATA_LEN; j++) {
// 				bucket_data[offset_i + j] = block_data[j];
// 			}
// 			meta.set_blockIndex_bit(i, block_list[i].getBlockIndex());
// 		}
// 		// full fill bucket
// 		for (int i = count; i < Configs.Z; i++) {
// 			int offset_i = offset[i] * Configs.BLOCK_DATA_LEN;
// 			for (int j = 0; j < Configs.BLOCK_DATA_LEN; j++) {
// 				bucket_data[offset_i + j] = 0;
// 			}
// 			if (i < Configs.REAL_BLOCK_COUNT) {// dummy block to fill real block space
// 				meta.set_blockIndex_bit(i, -1);
// 			}
// 		}
// 		Bucket bucket = new Bucket(bucket_id, bucket_data, meta);
// 		byte[] bucket_bytes = seria.bucketSerialize(bucket);
// 		byte[] header = MessageUtility.createMessageHeaderBytes(
// 				MessageUtility.ORAM_WRITEBUCKET, bucket_bytes.length);
// 		ByteBuffer requestBuffer = ByteBuffer.wrap(Bytes.concat(header, bucket_bytes));
// 		// byte[] responseBytes =
// 		// sendAndGetMessage(requestBuffer,MessageUtility.ORAM_WRITEBUCKET);
// 		// System.out.println("In shuffer, client WRITEBUCKET
// 		// successful!"+responseBytes[0]);
// 		sendAndGetMessage(requestBuffer, MessageUtility.ORAM_WRITEBUCKET);
// 		block_list = null;
// 		bucket_data = null;
// 		offset = null;
// 		bucket = null;
// 		bucket_bytes = null;
// 		requestBuffer = null;
// 		// responseBytes = null;
// 	}

// 	@Override
// 	public void early_reshuffle(int pathID, BucketMetadata[] meta_list) {
// 		// shuffle bucket in the path
// 		for (int pos_run = pathID, i = 0; pos_run >= 0; pos_run = (pos_run - 1) >> 1, i++) {
// 			if (meta_list[i].getRead_counter() >= (Configs.DUMMY_BLOCK_COUNT - 2)) {
// 				System.out.println("early reshuffle in pos " + pos_run);
// 				read_bucket(pos_run);
// 				write_bucket(pos_run);
// 			}
// 			if (pos_run == 0)
// 				break;
// 		}
// 	}

// 	@SuppressWarnings("rawtypes")
// 	public byte[] sendAndGetMessage(ByteBuffer requestBuffer, int messageType) {
// 		byte[] responseBytes = null;
// 		// send request to server
// 		try {
// 			while (requestBuffer.remaining() > 0) {
// 				Future requestBufferRead = mChannel.write(requestBuffer);
// 				try {
// 					requestBufferRead.get();
// 				} catch (InterruptedException | ExecutionException e) {
// 					// TODO Auto-generated catch block
// 					e.printStackTrace();
// 				}
// 			}

// 			// get response from server
// 			ByteBuffer typeAndSize = ByteBuffer.allocate(4 + 4);
// 			Future typeAndSizeRead = mChannel.read(typeAndSize);
// 			try {
// 				typeAndSizeRead.get();
// 			} catch (InterruptedException | ExecutionException e) {
// 				// TODO Auto-generated catch block
// 				e.printStackTrace();
// 			}
// 			typeAndSize.flip();
// 			int[] typeAndSizeInt = MessageUtility.parseTypeAndLength(typeAndSize);
// 			int type = typeAndSizeInt[0];// message type
// 			int size = typeAndSizeInt[1];// data size
// 			typeAndSize = null;

// 			ByteBuffer responseBuffer = ByteBuffer.allocate(size);
// 			while (responseBuffer.remaining() > 0) {
// 				Future responseBufferRead = mChannel.read(responseBuffer);
// 				responseBufferRead.get();
// 			}
// 			responseBuffer.flip();
// 			// check if it is current request corresponding response
// 			if (type == messageType) {
// 				responseBytes = new byte[size];
// 				responseBuffer.get(responseBytes);// read data into byte array
// 			} else {
// 				System.out.println("client get wrong when resieve response from server!");
// 			}
// 			responseBuffer = null;
// 		} catch (Exception e) {
// 			try {
// 				mChannel.close();
// 			} catch (IOException e1) {
// 			}
// 		}
// 		return responseBytes;
// 	}

// 	public static void main(String[] args) {
// 		int iterarion = 100;
// 		int blockid = 0;
// 		Random rand = new Random();
// 		// TODO Auto-generated method stub
// 		Client client = new Client();
// 		client.initServer();
// 		for (int i = 0; i < 10; i++) {
// 			byte[] data = new byte[Configs.BLOCK_DATA_LEN];
// 			Arrays.fill(data, (byte) i);
// 			client.oblivious_access(i, OPERATION.ORAM_ACCESS_WRITE, data);
// 		}
// 		byte[] newdata = new byte[Configs.BLOCK_DATA_LEN];
// 		Arrays.fill(newdata, (byte) 12);
// 		client.oblivious_access(3, OPERATION.ORAM_ACCESS_WRITE, newdata);
// 		for (int i = 0; i < iterarion; i++) {
// 			byte[] data = new byte[Configs.BLOCK_DATA_LEN];
// 			Arrays.fill(data, (byte) 1);
// 			blockid = rand.nextInt(10);
// 			data = client.oblivious_access(blockid, OPERATION.ORAM_ACCESS_READ, data);
// 			if (data != null) {
// 				System.out.println("block " + blockid + " data:");
// 				for (int j = 0; j < Configs.BLOCK_DATA_LEN; j++) {
// 					System.out.print(data[j] + " ");
// 				}
// 				System.out.println();
// 			} else {
// 				System.out.println("can't find block " + blockid + " in server storage");
// 			}
// 		}
// 		client.close(); // close the ThreadExecutor.
// 	}


// }
package com.client;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.AsynchronousChannelGroup;
import java.nio.channels.AsynchronousSocketChannel;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import com.google.common.primitives.Bytes;
import com.google.common.primitives.Ints;
import com.ringoram.*;
import com.ringoram.Configs.OPERATION;

import com.example.LSH;

/**
 * ORAMクライアント本体。
 *
 * 実験では、通常のRing ORAM baselineと、READ後のleaf再割り当てにLSHを使う
 * LSH Ring ORAMをこのクラスで切り替える。クライアントはposition mapとstashを保持し、
 * サーバにはbucket単位またはpath上の1ブロック単位でアクセスする。
 */
public class Client implements ClientInterface {

    private static int requestID = 0;

    protected InetSocketAddress serverAddress;
    protected AsynchronousChannelGroup mThreadGroup;
    protected AsynchronousSocketChannel mChannel;

    private int evict_count;
    private int evict_g;
    private int[] position_map;

    public Stash stash;
    public ByteSerialize seria;
    public MathUtility math;

    // LSH関連の状態。baselineではlshをnullにしてランダムleaf再割り当てを使う。
    private LSH lsh;
    private final int vectorDim;     // 348
    private final int leafBits;      // log2(LEAF_COUNT)
    private final boolean useLshLeafAssignment;
    private final boolean useCache;
    private int readCount;
    private int stashHitCount;
    private int serverReadCount;
    private boolean lastAccessStashHit;
    private String[] lshLeafMedoids;
    private int[] lshLeafMedoidLeafIds;
    private final String[] blockLshHashes;
    private long prefetchReadNanos;
    private long leafAssignmentNanos;
    private long delayedEvictNanos;
    private long refreshCheckNanos;
    private int singleEvictAttempts;
    private int singleEvictSuccesses;
    private int bucketRefreshAttempts;
    private int bucketRefreshSuccesses;
    private int fallbackEvictCount;
    private final int[] requestCounts = new int[7];

    @SuppressWarnings("rawtypes")
    public Client() {
        this(true, true);
    }

    @SuppressWarnings("rawtypes")
    public Client(boolean useLshLeafAssignment) {
        this(useLshLeafAssignment, true);
    }

    @SuppressWarnings("rawtypes")
    public Client(boolean useLshLeafAssignment, boolean useCache) {
        this.useLshLeafAssignment = useLshLeafAssignment;
        this.useCache = useCache;
        this.evict_count = 0;
        this.evict_g = 0;
        this.position_map = new int[Configs.BLOCK_COUNT];
        this.readCount = 0;
        this.stashHitCount = 0;
        this.serverReadCount = 0;
        this.lastAccessStashHit = false;
        this.lshLeafMedoids = null;
        this.lshLeafMedoidLeafIds = null;
        this.blockLshHashes = new String[Configs.BLOCK_COUNT];

        this.stash = new Stash();
        this.seria = new ByteSerialize();
        this.math = new MathUtility();

        // 1392 bytes = 348 floats
        this.vectorDim = Configs.BLOCK_DATA_LEN / 4;

        // leafBits = log2(LEAF_COUNT)
        this.leafBits = calcLeafBits(Configs.LEAF_COUNT);

        // 固定seedの256bit SimHashで、64bit時よりハミング距離の推定分散を抑える。
        try {
            int numBits = Math.max(256, leafBits);
            long seed = 42L;
            this.lsh = useLshLeafAssignment ? new LSH(numBits, vectorDim, seed) : null;
            if (useLshLeafAssignment) {
                System.out.println("LSH initialized. vectorDim=" + vectorDim + ", numBits=" + numBits);
            } else {
                System.out.println("Baseline Ring ORAM mode. READ reassignment uses random leaves.");
            }
        } catch (Exception e) {
            e.printStackTrace();
            System.out.println("WARNING: LSH init failed. Fallback to random leaf.");
            this.lsh = null;
        }
        System.out.println("Cache mode: " + (useCache ? "ENABLED" : "DISABLED"));

        // 起動直後のposition mapは全ブロックをランダムleafへ仮配置する。
        for (int i = 0; i < Configs.BLOCK_COUNT; i++) {
            this.position_map[i] = math.getRandomLeaf() + Configs.LEAF_START;
        }

        // サーバプロセスへ接続し、以降のORAM要求を同じチャネルで送信する。
        try {
            serverAddress = new InetSocketAddress(Configs.SERVER_HOSTNAME, Configs.SERVER_PORT);
            mThreadGroup = AsynchronousChannelGroup.withFixedThreadPool(
                    Configs.THREAD_FIXED,
                    Executors.defaultThreadFactory());
            mChannel = AsynchronousSocketChannel.open(mThreadGroup);
            Future connection = mChannel.connect(serverAddress);
            connection.get();
            System.out.println("client connect to server successful!!");
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    public int getReadCount() {
        return readCount;
    }

    public int getStashHitCount() {
        return stashHitCount;
    }

    public int getServerReadCount() {
        return serverReadCount;
    }

    public long getPrefetchReadNanos() { return prefetchReadNanos; }
    public long getLeafAssignmentNanos() { return leafAssignmentNanos; }
    public long getDelayedEvictNanos() { return delayedEvictNanos; }
    public long getRefreshCheckNanos() { return refreshCheckNanos; }
    public int getSingleEvictAttempts() { return singleEvictAttempts; }
    public int getSingleEvictSuccesses() { return singleEvictSuccesses; }
    public int getBucketRefreshAttempts() { return bucketRefreshAttempts; }
    public int getBucketRefreshSuccesses() { return bucketRefreshSuccesses; }
    public int getFallbackEvictCount() { return fallbackEvictCount; }
    public int getRequestCount(int messageType) {
        return messageType >= 0 && messageType < requestCounts.length ? requestCounts[messageType] : 0;
    }

    /** 初期配置の内部処理を実験統計や定期evictの進行状態から切り離す。 */
    public void resetExperimentState() {
        readCount = 0;
        stashHitCount = 0;
        serverReadCount = 0;
        lastAccessStashHit = false;
        evict_count = 0;
        evict_g = 0;
        prefetchReadNanos = 0L;
        leafAssignmentNanos = 0L;
        delayedEvictNanos = 0L;
        refreshCheckNanos = 0L;
        singleEvictAttempts = 0;
        singleEvictSuccesses = 0;
        bucketRefreshAttempts = 0;
        bucketRefreshSuccesses = 0;
        fallbackEvictCount = 0;
        Arrays.fill(requestCounts, 0);
    }

    public boolean wasLastAccessStashHit() {
        return lastAccessStashHit;
    }

    private static int calcLeafBits(int leafCount) {
        // leafCount が2の冪である前提。そうでなくても ceil(log2) 的に動かす。
        int bits = 0;
        int v = 1;
        while (v < leafCount) {
            v <<= 1;
            bits++;
        }
        return Math.max(bits, 1);
    }

    private static int hashToLeafByBandMajority(String hash, int leafBits, int leafCount) {
        if (hash == null || hash.isEmpty()) {
            throw new IllegalArgumentException("hash is empty");
        }
        if (leafBits <= 0) {
            throw new IllegalArgumentException("leafBits must be > 0");
        }

        int leafLocal = 0;
        for (int bit = 0; bit < leafBits; bit++) {
            int ones = 0;
            int total = 0;
            for (int i = bit; i < hash.length(); i += leafBits) {
                if (hash.charAt(i) == '1') {
                    ones++;
                }
                total++;
            }
            if (ones * 2 >= total) {
                leafLocal |= (1 << bit);
            }
        }
        return leafLocal % leafCount;
    }

    private static int hammingDistance(String a, String b) {
        if (a == null || b == null || a.length() != b.length()) {
            throw new IllegalArgumentException("hash length mismatch");
        }
        int distance = 0;
        for (int i = 0; i < a.length(); i++) {
            if (a.charAt(i) != b.charAt(i)) {
                distance++;
            }
        }
        return distance;
    }

    private int chooseLeafFromHash(String hash) {
        if (lshLeafMedoids == null || lshLeafMedoidLeafIds == null || lshLeafMedoids.length == 0) {
            return hashToLeafByBandMajority(hash, leafBits, Configs.LEAF_COUNT) + Configs.LEAF_START;
        }

        int bestCluster = 0;
        int bestDistance = Integer.MAX_VALUE;
        for (int i = 0; i < lshLeafMedoids.length; i++) {
            int distance = hammingDistance(hash, lshLeafMedoids[i]);
            if (distance < bestDistance) {
                bestDistance = distance;
                bestCluster = i;
            }
        }
        return lshLeafMedoidLeafIds[bestCluster];
    }

    private int chooseLeafForData(byte[] data) {
        return chooseLeafFromData(data);
    }

    private int chooseLeafFromHashOrRandom(String hash) {
        if (hash == null) {
            return math.getRandomLeaf() + Configs.LEAF_START;
        }
        return chooseLeafFromHash(hash);
    }

    private void buildLshLeafClusters(String dataDir, int[][] accessGroups) {
        if (lsh == null) {
            return;
        }

        // 実験で与えたアクセス群ごとに代表ハッシュを1つ選び、leafへ対応付ける。
        int clusterCount = Math.min(Configs.LEAF_COUNT, accessGroups.length);
        String[] medoids = new String[clusterCount];

        for (int groupId = 0; groupId < clusterCount; groupId++) {
            int[] group = accessGroups[groupId];
            String[] hashes = new String[group.length];
            int hashCount = 0;
            for (int blockId : group) {
                String path = dataDir + "/" + blockId + ".bin";
                try {
                    byte[] data = loadBinAsBlockData(path);
                    String hash = computeHashFromData(data);
                    if (hash != null) {
                        hashes[hashCount] = hash;
                        hashCount++;
                    }
                } catch (Exception e) {
                    System.out.println("[LSH-CLUSTER] skip block=" + blockId + " path=" + path
                            + " reason=" + e.getMessage());
                }
            }
            if (hashCount == 0) {
                continue;
            }

            // 群内の総ハミング距離が最小のハッシュをmedoidとして採用する。
            String bestMedoid = hashes[0];
            int bestTotalDistance = Integer.MAX_VALUE;
            for (int candidate = 0; candidate < hashCount; candidate++) {
                int totalDistance = 0;
                for (int other = 0; other < hashCount; other++) {
                    totalDistance += hammingDistance(hashes[candidate], hashes[other]);
                }
                if (totalDistance < bestTotalDistance) {
                    bestTotalDistance = totalDistance;
                    bestMedoid = hashes[candidate];
                }
            }
            medoids[groupId] = bestMedoid;
        }

        lshLeafMedoids = medoids;
        lshLeafMedoidLeafIds = new int[clusterCount];
        for (int c = 0; c < clusterCount; c++) {
            lshLeafMedoidLeafIds[c] = Configs.LEAF_START + c;
        }

        System.out.println("[LSH-CLUSTER-START] clusters=" + clusterCount
                + " source=accessGroupMedoids assignment=hashNearestMedoid");
        for (int groupId = 0; groupId < clusterCount; groupId++) {
            System.out.println("[LSH-CLUSTER] cluster=" + groupId
                    + " leaf=" + lshLeafMedoidLeafIds[groupId]
                    + " medoid=" + medoids[groupId]
                    + " blocks=" + Arrays.toString(accessGroups[groupId]));
        }
        System.out.println("[LSH-CLUSTER-END]");
    }

    private static final class HashClusterResult {
        final String[] medoids;
        final int[] assignment;

        HashClusterResult(String[] medoids, int[] assignment) {
            this.medoids = medoids;
            this.assignment = assignment;
        }
    }

    private HashClusterResult clusterHashes(String[] hashes, int clusterCount) {
        int hashCount = hashes.length;
        String[] medoids = new String[clusterCount];

        int firstMedoid = 0;
        int firstTotalDistance = Integer.MAX_VALUE;
        for (int candidate = 0; candidate < hashCount; candidate++) {
            int totalDistance = 0;
            for (int other = 0; other < hashCount; other++) {
                totalDistance += hammingDistance(hashes[candidate], hashes[other]);
            }
            if (totalDistance < firstTotalDistance) {
                firstTotalDistance = totalDistance;
                firstMedoid = candidate;
            }
        }
        medoids[0] = hashes[firstMedoid];

        for (int c = 1; c < clusterCount; c++) {
            int farthest = 0;
            int farthestDistance = -1;
            for (int i = 0; i < hashCount; i++) {
                int nearestDistance = Integer.MAX_VALUE;
                for (int j = 0; j < c; j++) {
                    nearestDistance = Math.min(nearestDistance,
                            hammingDistance(hashes[i], medoids[j]));
                }
                if (nearestDistance > farthestDistance) {
                    farthestDistance = nearestDistance;
                    farthest = i;
                }
            }
            medoids[c] = hashes[farthest];
        }

        int[] assignment = new int[hashCount];
        Arrays.fill(assignment, -1);
        for (int iter = 0; iter < 20; iter++) {
            boolean changed = false;
            for (int i = 0; i < hashCount; i++) {
                int bestCluster = 0;
                int bestDistance = Integer.MAX_VALUE;
                for (int c = 0; c < clusterCount; c++) {
                    int distance = hammingDistance(hashes[i], medoids[c]);
                    if (distance < bestDistance) {
                        bestDistance = distance;
                        bestCluster = c;
                    }
                }
                if (assignment[i] != bestCluster) {
                    assignment[i] = bestCluster;
                    changed = true;
                }
            }

            for (int c = 0; c < clusterCount; c++) {
                String bestMedoid = medoids[c];
                int bestTotalDistance = Integer.MAX_VALUE;
                for (int candidate = 0; candidate < hashCount; candidate++) {
                    if (assignment[candidate] != c) continue;
                    int totalDistance = 0;
                    for (int other = 0; other < hashCount; other++) {
                        if (assignment[other] == c) {
                            totalDistance += hammingDistance(hashes[candidate], hashes[other]);
                        }
                    }
                    if (totalDistance < bestTotalDistance) {
                        bestTotalDistance = totalDistance;
                        bestMedoid = hashes[candidate];
                    }
                }
                medoids[c] = bestMedoid;
            }
            if (!changed) break;
        }
        return new HashClusterResult(medoids, assignment);
    }

    private double silhouetteScore(String[] hashes, HashClusterResult result) {
        int hashCount = hashes.length;
        int clusterCount = result.medoids.length;
        double totalScore = 0.0;

        for (int i = 0; i < hashCount; i++) {
            int ownCluster = result.assignment[i];
            int ownCount = 0;
            double ownDistance = 0.0;
            for (int j = 0; j < hashCount; j++) {
                if (i != j && result.assignment[j] == ownCluster) {
                    ownDistance += hammingDistance(hashes[i], hashes[j]);
                    ownCount++;
                }
            }
            if (ownCount == 0) continue;
            double a = ownDistance / ownCount;

            double b = Double.POSITIVE_INFINITY;
            for (int c = 0; c < clusterCount; c++) {
                if (c == ownCluster) continue;
                int otherCount = 0;
                double otherDistance = 0.0;
                for (int j = 0; j < hashCount; j++) {
                    if (result.assignment[j] == c) {
                        otherDistance += hammingDistance(hashes[i], hashes[j]);
                        otherCount++;
                    }
                }
                if (otherCount > 0) {
                    b = Math.min(b, otherDistance / otherCount);
                }
            }
            if (Double.isFinite(b) && Math.max(a, b) > 0.0) {
                totalScore += (b - a) / Math.max(a, b);
            }
        }
        return totalScore / hashCount;
    }

    private void buildLshLeafClustersAuto(String dataDir, int nBlocks) {
        if (lsh == null) {
            return;
        }

        // カテゴリ情報を使わず、全ブロックのLSH hashだけを読み込む。
        String[] hashes = new String[nBlocks];
        int[] blockIds = new int[nBlocks];
        int hashCount = 0;
        for (int i = 0; i < nBlocks; i++) {
            String path = dataDir + "/" + i + ".bin";
            try {
                byte[] data = loadBinAsBlockData(path);
                String hash = computeHashFromData(data);
                if (hash != null) {
                    if (i < blockLshHashes.length) {
                        blockLshHashes[i] = hash;
                    }
                    hashes[hashCount] = hash;
                    blockIds[hashCount] = i;
                    hashCount++;
                }
            } catch (Exception e) {
                System.out.println("[LSH-CLUSTER] skip block=" + i + " path=" + path
                        + " reason=" + e.getMessage());
            }
        }
        if (hashCount < 3) {
            System.out.println("[LSH-AUTO-CLUSTER] insufficientHashes=" + hashCount
                    + " fallback=bandMajority");
            return;
        }

        hashes = Arrays.copyOf(hashes, hashCount);
        blockIds = Arrays.copyOf(blockIds, hashCount);
        int maxClusters = Math.min(Configs.LEAF_COUNT, hashCount - 1);
        HashClusterResult selected = null;
        double selectedScore = Double.NEGATIVE_INFINITY;

        System.out.println("[LSH-AUTO-CLUSTER-START] candidates=2-" + maxClusters
                + " source=hashOnly metric=hamming selection=silhouette");
        for (int clusterCount = 2; clusterCount <= maxClusters; clusterCount++) {
            HashClusterResult candidate = clusterHashes(hashes, clusterCount);
            double score = silhouetteScore(hashes, candidate);
            System.out.println("[LSH-AUTO-CLUSTER] k=" + clusterCount
                    + " silhouette=" + String.format(java.util.Locale.ROOT, "%.4f", score));
            if (score > selectedScore) {
                selectedScore = score;
                selected = candidate;
            }
        }

        if (selected == null) return;
        int clusterCount = selected.medoids.length;
        lshLeafMedoids = selected.medoids;
        lshLeafMedoidLeafIds = new int[clusterCount];
        for (int c = 0; c < clusterCount; c++) {
            lshLeafMedoidLeafIds[c] = Configs.LEAF_START + c;
        }

        System.out.println("[LSH-AUTO-CLUSTER-SELECTED] clusters=" + clusterCount
                + " silhouette=" + String.format(java.util.Locale.ROOT, "%.4f", selectedScore));
        for (int c = 0; c < clusterCount; c++) {
            StringBuilder blocks = new StringBuilder();
            for (int i = 0; i < hashCount; i++) {
                if (selected.assignment[i] == c) {
                    if (blocks.length() > 0) {
                        blocks.append(",");
                    }
                    blocks.append(blockIds[i]);
                }
            }
            System.out.println("[LSH-CLUSTER] cluster=" + c
                    + " leaf=" + lshLeafMedoidLeafIds[c]
                    + " medoid=" + lshLeafMedoids[c]
                    + " blocks=[" + blocks + "]");
        }
        System.out.println("[LSH-AUTO-CLUSTER-END]");
    }

    private String computeHashFromData(byte[] data) {
        if (lsh == null || data == null) {
            return null;
        }
        int needBytes = vectorDim * 4;
        if (data.length < needBytes) {
            return null;
        }

        // .binはfloat配列をlittle-endianで保存している前提で復元する。
        ByteBuffer bb = ByteBuffer.wrap(data, 0, needBytes).order(ByteOrder.LITTLE_ENDIAN);
        float[] vec = new float[vectorDim];
        for (int i = 0; i < vectorDim; i++) {
            vec[i] = bb.getFloat();
        }
        return lsh.computeHash(vec);
    }

    private void printBinHashes(String dataDir, int nBlocks) {
        if (lsh == null) {
            System.out.println("[LSH-HASH] skipped because LSH is disabled.");
            return;
        }

        // 実験前に、各.binがどのhash/leafへ分類されるかを可視化する。
        System.out.println("[LSH-HASH-START] dataDir=" + dataDir + " nBlocks=" + nBlocks);
        for (int i = 0; i < nBlocks; i++) {
            String path = dataDir + "/" + i + ".bin";
            try {
                byte[] data = loadBinAsBlockData(path);
                String hash = computeHashFromData(data);
                int leaf = chooseLeafFromHashOrRandom(hash);
                System.out.println("[LSH-HASH] block=" + i
                        + " path=" + path
                        + " hash=" + hash
                        + " leaf=" + leaf);
            } catch (Exception e) {
                System.out.println("[LSH-HASH] block=" + i
                        + " path=" + path
                        + " failed=" + e.getMessage());
            }
        }
        System.out.println("[LSH-HASH-END]");
    }

    public void initServer() {
        ByteBuffer header = MessageUtility.createMessageHeaderBuffer(MessageUtility.ORAM_INIT, 0);
        byte[] responseBytes = sendAndGetMessage(header, MessageUtility.ORAM_INIT);
        System.out.println("client INIT server successful!" + responseBytes[0]);
    }

    public void close() {
        try {
            mChannel.close();
            mThreadGroup.shutdown();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    /**
     * ブロックデータ(1392 bytes)を float[348] (Little Endian) として解釈して LSH にかけ、
     * newLeaf を決める。失敗時はランダム葉にフォールバック。
     */
    private int chooseLeafFromData(byte[] data) {
        if (lsh == null || data == null) {
            return math.getRandomLeaf() + Configs.LEAF_START;
        }
        int needBytes = vectorDim * 4;
        if (data.length < needBytes) {
            return math.getRandomLeaf() + Configs.LEAF_START;
        }

        return chooseLeafFromHashOrRandom(computeHashFromData(data));
    }

    /**
     * ORAMアクセスの中心処理。
     *
     * READではstashを先に確認し、hitならサーバへ行かずに返す。
     * miss時はbaselineが従来の目的ブロック+dummy読み、LSHが目的ブロックに加えて
     * hashが最も近い実ブロックを最大1個prefetchする。READ後のnewLeafは再割り当てする。
     */
    public byte[] oblivious_access(int blockIndex, OPERATION op, byte[] newdata) {
        requestID++;
        lastAccessStashHit = false;

        Block block = null;
        byte[] readData = null;
        BucketMetadata[] lshReadMeta = null;
        if (op == OPERATION.ORAM_ACCESS_READ) {
            readCount++;
        }

        // 今回たどる葉
        int position = position_map[blockIndex];

        // WRITE時は初期配置をランダムに決める。LSHはREAD後の再割り当てで使う。
        int position_new_write = -1;
        if (op == OPERATION.ORAM_ACCESS_WRITE) {
            position_new_write = math.getRandomLeaf() + Configs.LEAF_START;
            position_map[blockIndex] = position_new_write;
        }

        // stashは常にORAM内部で使うが、キャッシュ有効時だけREADのサーバアクセスを省略する。
        block = stash.find_by_blockIndex(blockIndex);
        if (block != null && op == OPERATION.ORAM_ACCESS_READ && useCache) {
            lastAccessStashHit = true;
            stashHitCount++;
            System.out.println("[STASH-HIT] blockIndex=" + blockIndex
                    + " leaf=" + block.getLeaf_id());
        } else if (op == OPERATION.ORAM_ACCESS_READ) {
            if (block != null) {
                System.out.println("[CACHE-BYPASS] blockIndex=" + blockIndex
                        + " leaf=" + block.getLeaf_id());
            }
            serverReadCount++;
            if (useLshLeafAssignment) {
                // 各bucketから1スロット読み、目的ブロックと最類似候補1個だけを個別に返す。
                long phaseStart = System.nanoTime();
                lshReadMeta = read_path_prefetch_real(position, blockIndex);
                prefetchReadNanos += System.nanoTime() - phaseStart;
            } else {
                read_path(position, blockIndex);
            }
            block = stash.find_by_blockIndex(blockIndex);
        } else if (block == null) {
            read_path(position, blockIndex);
            block = stash.find_by_blockIndex(blockIndex);
        }

        if (op == OPERATION.ORAM_ACCESS_WRITE) {
            if (block == null) {
                block = new Block(blockIndex, position_new_write, newdata);
                stash.add(block);
            } else {
                block.setData(newdata);
                stash.update_leaf_id(blockIndex, position_new_write);
            }
            readData = block.getData();

        } else { // READ
            if (block != null) {
                readData = block.getData();
                int position_new;
                if (useLshLeafAssignment) {
                    long phaseStart = System.nanoTime();
                    // .binから事前計算済みのhashを再利用し、READごとの256超平面計算を避ける。
                    String readHash = blockIndex >= 0 && blockIndex < blockLshHashes.length
                            ? blockLshHashes[blockIndex] : null;
                    if (readHash == null) {
                        readHash = computeHashFromData(readData);
                    }
                    position_new = chooseLeafFromHashOrRandom(readHash);
                    leafAssignmentNanos += System.nanoTime() - phaseStart;
                    System.out.println("[LSH-READ] blockIndex=" + blockIndex
                            + " oldLeaf=" + position
                            + " hash=" + readHash
                            + " newLeaf=" + position_new);
                } else {
                    position_new = math.getRandomLeaf() + Configs.LEAF_START;
                    System.out.println("[BASELINE-READ] blockIndex=" + blockIndex
                            + " oldLeaf=" + position
                            + " newLeaf=" + position_new);
                }

                position_map[blockIndex] = position_new;
                stash.update_leaf_id(blockIndex, position_new);
            } else {
                readData = null;
            }
        }

        if (useLshLeafAssignment) {
            // LSHモードでは評価対象のREAD後だけ、遅延カウントに基づく単体evictを行う。
            // 初期WRITE中に動かすと、後半ブロックだけがstashに残って実験条件が偏る。
            if (op == OPERATION.ORAM_ACCESS_READ) {
                // stash hitではbucketを消費しないためrefresh確認も不要。
                // missではprefetch前に取得済みのmetadataへ今回READの+1を加味して判定する。
                if (!lastAccessStashHit && lshReadMeta != null) {
                    long refreshStart = System.nanoTime();
                    refresh_exhausted_buckets(position, lshReadMeta, true);
                    refreshCheckNanos += System.nanoTime() - refreshStart;
                }
                long phaseStart = System.nanoTime();
                delayed_single_evict_after_access(blockIndex);
                delayedEvictNanos += System.nanoTime() - phaseStart;
            } else {
                // 初期WRITEは従来どおり、処理後のmetadataを取得してdummy枯渇を確認する。
                BucketMetadata[] meta_list = get_metadata(position);
                refresh_exhausted_buckets(position, meta_list, false);
            }
        } else {
            // baselineは既存通り、一定アクセスごとにpath単位evictを行う。
            evict_count = (evict_count + 1) % Configs.SHUFFLE_RATE;
            if (evict_count == 0) {
                evict_path(math.gen_reverse_lexicographic(evict_g, Configs.BUCKET_COUNT, Configs.HEIGHT));
                evict_g = (evict_g + 1) % Configs.LEAF_COUNT;
            }

            // baselineは既存通り、dummy枯渇を防ぐearly reshuffleも維持する。
            BucketMetadata[] meta_list = get_metadata(position);
            early_reshuffle(position, meta_list);
        }

        return readData;
    }

    @Override
    public void read_path(int pathID, int blockIndex) {
        // path上のメタデータを先に取得し、目的ブロックまたはdummyのoffsetを決める。
        BucketMetadata[] meta_list = get_metadata(pathID);
        read_block(pathID, blockIndex, meta_list);
    }

    public void read_full_path_to_stash(int pathID) {
        // LSHモード専用のプリフェッチ: path上の全bucketを読み、実ブロックをstashへ入れる。
        for (int pos_run = pathID; pos_run >= 0; pos_run = (pos_run - 1) >> 1) {
            read_bucket(pos_run);
            if (pos_run == 0) break;
        }
    }

    public BucketMetadata[] read_path_prefetch_real(int pathID, int targetBlockIndex) {
        BucketMetadata[] metaList = get_metadata(pathID);
        int[] readOffsets = new int[Configs.HEIGHT];
        int targetLevel = -1;
        int targetOffset = -1;

        // まず目的ブロックの階層を確定する。同じbucketから2スロット読まないためにも使う。
        for (int i = 0; i < Configs.HEIGHT; i++) {
            BucketMetadata meta = metaList[i];
            for (int slot = 0; slot < Configs.REAL_BLOCK_COUNT; slot++) {
                int offset = meta.get_offset()[slot];
                if (meta.get_block_index()[slot] == targetBlockIndex
                        && meta.getValid_bits()[offset] == (byte) 1) {
                    targetLevel = i;
                    targetOffset = offset;
                    break;
                }
            }
            if (targetLevel >= 0) break;
        }

        int prefetchLevel = -1;
        int prefetchOffset = -1;
        int prefetchBlockId = -1;
        int bestDistance = Integer.MAX_VALUE;
        String targetHash = targetBlockIndex >= 0 && targetBlockIndex < blockLshHashes.length
                ? blockLshHashes[targetBlockIndex] : null;

        // 目的ブロックとは別bucketにある候補から、hashのHamming距離が最小の1個だけを選ぶ。
        if (targetHash != null) {
            for (int i = 0; i < Configs.HEIGHT; i++) {
                if (i == targetLevel) continue;
                BucketMetadata meta = metaList[i];
                for (int slot = 0; slot < Configs.REAL_BLOCK_COUNT; slot++) {
                    int blockId = meta.get_block_index()[slot];
                    int offset = meta.get_offset()[slot];
                    if (blockId < 0 || blockId >= blockLshHashes.length
                            || blockId == targetBlockIndex
                            || meta.getValid_bits()[offset] != (byte) 1
                            || blockLshHashes[blockId] == null
                            || stash.find_by_blockIndex(blockId) != null) {
                        continue;
                    }
                    int distance = hammingDistance(targetHash, blockLshHashes[blockId]);
                    if (distance < bestDistance) {
                        bestDistance = distance;
                        prefetchLevel = i;
                        prefetchOffset = offset;
                        prefetchBlockId = blockId;
                    }
                }
            }
        }

        for (int i = 0; i < Configs.HEIGHT; i++) {
            BucketMetadata meta = metaList[i];
            if (i == targetLevel) {
                readOffsets[i] = targetOffset;
            } else if (i == prefetchLevel) {
                readOffsets[i] = prefetchOffset;
            } else {
                readOffsets[i] = math.get_random_dummy(meta.getValid_bits(), meta.get_offset());
            }
        }

        byte[] request = Ints.toByteArray(pathID);
        for (int offset : readOffsets) {
            request = Bytes.concat(request, Ints.toByteArray(offset));
        }
        request = Bytes.concat(request, Ints.toByteArray(targetLevel), Ints.toByteArray(prefetchLevel));
        byte[] header = MessageUtility.createMessageHeaderBytes(
                MessageUtility.ORAM_READBLOCKS_PREFETCH, request.length);
        byte[] response = sendAndGetMessage(
                ByteBuffer.wrap(Bytes.concat(header, request)),
                MessageUtility.ORAM_READBLOCKS_PREFETCH);

        int expectedLength = 2 * Configs.BLOCK_DATA_LEN;
        if (response == null || response.length != expectedLength) {
            throw new IllegalStateException("Invalid prefetch response length: "
                    + (response == null ? -1 : response.length));
        }
        if (targetLevel >= 0) {
            byte[] targetData = Arrays.copyOfRange(response, 0, Configs.BLOCK_DATA_LEN);
            stash.add(new Block(targetBlockIndex, position_map[targetBlockIndex], targetData));
        }
        if (prefetchLevel >= 0) {
            byte[] prefetchData = Arrays.copyOfRange(
                    response, Configs.BLOCK_DATA_LEN, 2 * Configs.BLOCK_DATA_LEN);
            stash.add(new Block(prefetchBlockId, position_map[prefetchBlockId], prefetchData));
        }
        return metaList;
    }

    /**
     * 空のサーバへ初期WRITEされたLSHブロックを、計測開始前に確実に配置する。
     * leafからrootへ書くことで、leafであふれたブロックを祖先bucketへ収容する。
     */
    public void finalizeLshInitialPlacement() {
        for (int bucketId = Configs.BUCKET_COUNT - 1; bucketId >= 0 && stash.size() > 0; bucketId--) {
            write_bucket(bucketId);
        }
        if (stash.size() != 0) {
            throw new IllegalStateException(
                    "LSH initial placement failed: remaining stash blocks=" + stash.size());
        }
    }

    public BucketMetadata[] get_metadata(int pathID) {
        // サーバからpath上の全bucketメタデータをまとめて取得する。
        byte[] pos = Ints.toByteArray(pathID);
        byte[] header = MessageUtility.createMessageHeaderBytes(MessageUtility.ORAM_GETMETA, pos.length);
        ByteBuffer requestBuffer = ByteBuffer.wrap(Bytes.concat(header, pos));
        byte[] responseBytes = sendAndGetMessage(requestBuffer, MessageUtility.ORAM_GETMETA);

        BucketMetadata[] meta_list = new BucketMetadata[Configs.HEIGHT];
        int startIndex = 0;
        int index = 0;

        for (int pos_run = pathID; pos_run >= 0; pos_run = (pos_run - 1) >> 1) {
            byte[] meta_bytes = Arrays.copyOfRange(responseBytes, startIndex, startIndex + Configs.METADATA_BYTES_LEN);
            meta_list[index] = seria.metadataFromSerialize(meta_bytes);
            startIndex += Configs.METADATA_BYTES_LEN;
            index++;
            if (pos_run == 0) break;
        }
        return meta_list;
    }

    public void read_block(int pathID, int blockIndex, BucketMetadata[] meta_list) {
        // Ring ORAMの通常READ: 各bucketから読むoffsetを1つずつ選ぶ。
        boolean found = false;
        int[] read_offset = new int[Configs.HEIGHT];

        for (int i = 0, pos_run = pathID; pos_run >= 0; pos_run = (pos_run - 1) >> 1, i++) {
            if (found) {
                read_offset[i] = math.get_random_dummy(meta_list[i].getValid_bits(), meta_list[i].get_offset());
            } else {
                for (int j = 0; j < Configs.REAL_BLOCK_COUNT; j++) {
                    int offset = meta_list[i].get_offset()[j];
                    if ((meta_list[i].get_block_index()[j] == blockIndex) &&
                        (meta_list[i].getValid_bits()[offset] == 1)) {
                        read_offset[i] = offset;
                        found = true;
                        break;
                    }
                }
                if (!found) {
                    read_offset[i] = math.get_random_dummy(meta_list[i].getValid_bits(), meta_list[i].get_offset());
                }
            }
            if (pos_run == 0) break;
        }

        byte[][] read_offset_2d_bytes = new byte[Configs.HEIGHT][];
        for (int i = 0; i < Configs.HEIGHT; i++) {
            read_offset_2d_bytes[i] = Ints.toByteArray(read_offset[i]);
        }
        byte[] read_offset_bytes = read_offset_2d_bytes[0];
        for (int i = 1; i < Configs.HEIGHT; i++) {
            read_offset_bytes = Bytes.concat(read_offset_bytes, read_offset_2d_bytes[i]);
        }

        byte[] pos_bytes = Ints.toByteArray(pathID);
        byte[] requestBytes = Bytes.concat(pos_bytes, read_offset_bytes);
        byte[] header = MessageUtility.createMessageHeaderBytes(MessageUtility.ORAM_READBLOCK, requestBytes.length);
        ByteBuffer requestBuffer = ByteBuffer.wrap(Bytes.concat(header, requestBytes));

        // サーバは各bucketから1ブロックずつ読み、XORした結果を返す。
        byte[] responseBytes = sendAndGetMessage(requestBuffer, MessageUtility.ORAM_READBLOCK);
        if (found) {
            Block blk = new Block(blockIndex, pathID, responseBytes);
            stash.add(blk);
        }
    }

    @Override
    public void evict_path(int pathID) {
        // Evictでは対象path上のbucketをstashへ吸い上げてから、同じpathへ書き戻す。
        for (int pos_run = pathID; pos_run >= 0; pos_run = (pos_run - 1) >> 1) {
            read_bucket(pos_run);
            if (pos_run == 0) break;
        }
        for (int pos_run = pathID; pos_run >= 0; pos_run = (pos_run - 1) >> 1) {
            write_bucket(pos_run);
            if (pos_run == 0) break;
        }
    }

    public void read_bucket(int bucket_id) {
        // bucket全体を取得し、有効な実ブロックだけをstashに追加する。
        byte[] bucket_id_bytes = Ints.toByteArray(bucket_id);
        byte[] header = MessageUtility.createMessageHeaderBytes(MessageUtility.ORAM_READBUCKET, bucket_id_bytes.length);
        ByteBuffer requestBuffer = ByteBuffer.wrap(Bytes.concat(header, bucket_id_bytes));

        byte[] responseBytes = sendAndGetMessage(requestBuffer, MessageUtility.ORAM_READBUCKET);
        Bucket bucket = seria.bucketFromSerialize(responseBytes);

        BucketMetadata meta = bucket.getBucket_meta();
        int[] block_index = meta.get_block_index();
        int[] offset = meta.get_offset();
        byte[] valid_bits = meta.getValid_bits();

        for (int i = 0; i < Configs.REAL_BLOCK_COUNT; i++) {
            if ((block_index[i] >= 0) && (valid_bits[offset[i]] == (byte) 1)) {
                byte[] block_data = bucket.getBlock(offset[i]);
                stash.add(new Block(block_index[i], position_map[block_index[i]], block_data));
            }
        }
    }

    private void delayed_single_evict_after_access(int accessedBlockIndex) {
        // アクセスされたブロックは最近使われたものとして保持し、それ以外の寿命だけ減らす。
        for (Block block : stash.blocksSnapshot()) {
            if (block.getBlockIndex() == accessedBlockIndex) {
                block.setEvictCount(Configs.DEFAULT_DELAYED_EVICT_COUNT);
            } else {
                block.decrementEvictCount();
            }
        }

        // stashに余裕がある間は期限切れブロックも保持し、再アクセスによるhitを優先する。
        if (stash.size() > Configs.SOFT_STASH_LIMIT) {
            Set<Integer> attempted = new HashSet<Integer>();
            int singleEvictCount = 0;
            while (singleEvictCount < Configs.MAX_SINGLE_EVICT_PER_ACCESS
                    && stash.size() > Configs.SOFT_STASH_LIMIT) {
                Block candidate = selectDelayedEvictCandidate(accessedBlockIndex, attempted);
                if (candidate == null) {
                    break;
                }
                attempted.add(candidate.getBlockIndex());
                singleEvictAttempts++;
                if (single_evict_block(candidate)) {
                    singleEvictSuccesses++;
                    singleEvictCount++;
                } else {
                    // bucketが満杯などで失敗した場合は、次回以降に再試行する。
                    candidate.setEvictCount(0);
                    singleEvictCount++;
                }
            }
        }

        if (stash.size() > Configs.HARD_STASH_LIMIT) {
            // 非常時だけ既存のpath evictをfallbackとして使う。
            int fallbackPath = math.gen_reverse_lexicographic(evict_g, Configs.BUCKET_COUNT, Configs.HEIGHT);
            System.out.println("[DELAYED-EVICT-FALLBACK] stashSize=" + stash.size()
                    + " hardLimit=" + Configs.HARD_STASH_LIMIT
                    + " path=" + fallbackPath);
            evict_path(fallbackPath);
            fallbackEvictCount++;
            evict_g = (evict_g + 1) % Configs.LEAF_COUNT;
        }
    }

    private Block selectDelayedEvictCandidate(int accessedBlockIndex, Set<Integer> attempted) {
        Block best = null;
        for (Block block : stash.blocksSnapshot()) {
            int blockIndex = block.getBlockIndex();
            if (blockIndex == accessedBlockIndex || attempted.contains(blockIndex)) {
                continue;
            }
            if (block.getEvictCount() > 0) {
                continue;
            }
            if (best == null || block.getEvictCount() < best.getEvictCount()) {
                best = block;
            }
        }
        return best;
    }

    private boolean single_evict_block(Block target) {
        if (target == null) {
            return false;
        }
        int leaf = target.getLeaf_id();
        if (leaf < Configs.LEAF_START || leaf >= Configs.BUCKET_COUNT) {
            return false;
        }

        for (int pos_run = leaf; pos_run >= 0; pos_run = (pos_run - 1) >> 1) {
            if (try_single_evict_to_bucket(target, pos_run)) {
                System.out.println("[SINGLE-EVICT] blockIndex=" + target.getBlockIndex()
                        + " bucket=" + pos_run
                        + " leaf=" + leaf
                        + " stashSize=" + stash.size());
                return true;
            }
            if (pos_run == 0) {
                break;
            }
        }

        System.out.println("[SINGLE-EVICT-FAIL] blockIndex=" + target.getBlockIndex()
                + " leaf=" + leaf
                + " stashSize=" + stash.size());
        return false;
    }

    private boolean try_single_evict_to_bucket(Block target, int bucket_id) {
        Bucket bucket = read_bucket_object(bucket_id);
        if (bucket == null) {
            return false;
        }

        BucketMetadata meta = bucket.getBucket_meta();
        int[] block_index = meta.get_block_index();
        int[] offset = meta.get_offset();
        byte[] valid_bits = meta.getValid_bits();
        byte[] bucket_data = bucket.getBucket_data();

        // 既に同じブロックが有効な状態で同じpath上にある場合は、dataだけ更新してstashから外す。
        for (int i = 0; i < Configs.REAL_BLOCK_COUNT; i++) {
            int offset_i = offset[i];
            if (block_index[i] == target.getBlockIndex() && valid_bits[offset_i] == (byte) 1) {
                write_block_to_bucket_data(bucket_data, offset_i, target.getData());
                if (write_bucket_object(bucket)) {
                    return stash.remove_by_blockIndex(target.getBlockIndex());
                }
                return false;
            }
        }

        // 空き枠、または既に無効化された枠を再利用して1ブロックだけ追加する。
        for (int i = 0; i < Configs.REAL_BLOCK_COUNT; i++) {
            int offset_i = offset[i];
            if (block_index[i] < 0 || valid_bits[offset_i] == (byte) 0) {
                write_block_to_bucket_data(bucket_data, offset_i, target.getData());
                meta.set_blockIndex_bit(i, target.getBlockIndex());
                valid_bits[offset_i] = (byte) 1;
                meta.setValid_bits(valid_bits);
                if (write_bucket_object(bucket)) {
                    return stash.remove_by_blockIndex(target.getBlockIndex());
                }
                return false;
            }
        }

        return false;
    }

    private Bucket read_bucket_object(int bucket_id) {
        byte[] bucket_id_bytes = Ints.toByteArray(bucket_id);
        byte[] header = MessageUtility.createMessageHeaderBytes(MessageUtility.ORAM_READBUCKET, bucket_id_bytes.length);
        ByteBuffer requestBuffer = ByteBuffer.wrap(Bytes.concat(header, bucket_id_bytes));
        byte[] responseBytes = sendAndGetMessage(requestBuffer, MessageUtility.ORAM_READBUCKET);
        if (responseBytes == null || responseBytes.length == 0) {
            return null;
        }
        return seria.bucketFromSerialize(responseBytes);
    }

    private boolean write_bucket_object(Bucket bucket) {
        byte[] bucket_bytes = seria.bucketSerialize(bucket);
        byte[] header = MessageUtility.createMessageHeaderBytes(MessageUtility.ORAM_WRITEBUCKET, bucket_bytes.length);
        ByteBuffer requestBuffer = ByteBuffer.wrap(Bytes.concat(header, bucket_bytes));
        byte[] response = sendAndGetMessage(requestBuffer, MessageUtility.ORAM_WRITEBUCKET);
        return response != null && response.length > 0 && response[0] == (byte) 1;
    }

    private void write_block_to_bucket_data(byte[] bucket_data, int offset, byte[] block_data) {
        int offset_i = offset * Configs.BLOCK_DATA_LEN;
        Arrays.fill(bucket_data, offset_i, offset_i + Configs.BLOCK_DATA_LEN, (byte) 0);
        if (block_data != null) {
            System.arraycopy(block_data, 0, bucket_data, offset_i,
                    Math.min(block_data.length, Configs.BLOCK_DATA_LEN));
        }
    }

    private void refresh_exhausted_buckets(
            int pathID, BucketMetadata[] meta_list, boolean metadataCapturedBeforeRead) {
        // LSHモード用のdummy回復処理。stashからのevictはせず、サーバ上の有効ブロックだけを保持する。
        for (int pos_run = pathID, i = 0; pos_run >= 0; pos_run = (pos_run - 1) >> 1, i++) {
            int effectiveReadCounter = meta_list[i].getRead_counter()
                    + (metadataCapturedBeforeRead ? 1 : 0);
            if (effectiveReadCounter >= (Configs.DUMMY_BLOCK_COUNT - 2)) {
                System.out.println("[BUCKET-REFRESH] pos=" + pos_run);
                bucketRefreshAttempts++;
                if (refresh_bucket_preserving_valid_blocks(pos_run)) {
                    bucketRefreshSuccesses++;
                }
            }
            if (pos_run == 0) {
                break;
            }
        }
    }

    private boolean refresh_bucket_preserving_valid_blocks(int bucket_id) {
        Bucket oldBucket = read_bucket_object(bucket_id);
        if (oldBucket == null) {
            return false;
        }

        BucketMetadata oldMeta = oldBucket.getBucket_meta();
        int[] oldBlockIndex = oldMeta.get_block_index();
        int[] oldOffset = oldMeta.get_offset();
        byte[] oldValidBits = oldMeta.getValid_bits();

        BucketMetadata newMeta = new BucketMetadata();
        newMeta.init_block_index();
        newMeta.set_offset(math.get_random_permutation(Configs.Z));
        int[] newOffset = newMeta.get_offset();
        byte[] newBucketData = new byte[Configs.Z * Configs.BLOCK_DATA_LEN];

        int count = 0;
        for (int i = 0; i < Configs.REAL_BLOCK_COUNT; i++) {
            int oldOffset_i = oldOffset[i];
            if (oldBlockIndex[i] >= 0 && oldValidBits[oldOffset_i] == (byte) 1) {
                int newOffset_i = newOffset[count];
                write_block_to_bucket_data(newBucketData, newOffset_i, oldBucket.getBlock(oldOffset_i));
                newMeta.set_blockIndex_bit(count, oldBlockIndex[i]);
                count++;
            }
        }

        Bucket refreshed = new Bucket(bucket_id, newBucketData, newMeta);
        return write_bucket_object(refreshed);
    }

    public void write_bucket(int bucket_id) {
        // stashからこのbucketに配置可能なブロックを取り出し、bucketを再構成する。
        BucketMetadata meta = new BucketMetadata();
        Block[] block_list = new Block[Configs.REAL_BLOCK_COUNT];

        int count = stash.remove_by_bucket(bucket_id, Configs.REAL_BLOCK_COUNT, block_list);

        // 実ブロックとdummyの配置offsetを毎回ランダム化する。
        meta.set_offset(math.get_random_permutation(Configs.Z));
        int[] offset = meta.get_offset();

        byte[] bucket_data = new byte[Configs.Z * Configs.BLOCK_DATA_LEN];
        for (int i = 0; i < count; i++) {
            int offset_i = offset[i] * Configs.BLOCK_DATA_LEN;
            byte[] block_data = block_list[i].getData();
            for (int j = 0; j < Configs.BLOCK_DATA_LEN; j++) {
                bucket_data[offset_i + j] = block_data[j];
            }
            meta.set_blockIndex_bit(i, block_list[i].getBlockIndex());
        }

        for (int i = count; i < Configs.Z; i++) {
            int offset_i = offset[i] * Configs.BLOCK_DATA_LEN;
            Arrays.fill(bucket_data, offset_i, offset_i + Configs.BLOCK_DATA_LEN, (byte) 0);
            if (i < Configs.REAL_BLOCK_COUNT) {
                meta.set_blockIndex_bit(i, -1);
            }
        }

        Bucket bucket = new Bucket(bucket_id, bucket_data, meta);
        byte[] bucket_bytes = seria.bucketSerialize(bucket);
        byte[] header = MessageUtility.createMessageHeaderBytes(MessageUtility.ORAM_WRITEBUCKET, bucket_bytes.length);
        ByteBuffer requestBuffer = ByteBuffer.wrap(Bytes.concat(header, bucket_bytes));

        sendAndGetMessage(requestBuffer, MessageUtility.ORAM_WRITEBUCKET);
    }

    @Override
    public void early_reshuffle(int pathID, BucketMetadata[] meta_list) {
        // bucketのdummyが枯渇しそうなら、そのbucketを読み出して即座に書き戻す。
        for (int pos_run = pathID, i = 0; pos_run >= 0; pos_run = (pos_run - 1) >> 1, i++) {
            if (meta_list[i].getRead_counter() >= (Configs.DUMMY_BLOCK_COUNT - 2)) {
                System.out.println("early reshuffle in pos " + pos_run);
                read_bucket(pos_run);
                write_bucket(pos_run);
            }
            if (pos_run == 0) break;
        }
    }

    @SuppressWarnings("rawtypes")
    public byte[] sendAndGetMessage(ByteBuffer requestBuffer, int messageType) {
        // requestを送信し、同じmessageTypeのresponse payloadだけを返す。
        byte[] responseBytes = null;
        if (messageType >= 0 && messageType < requestCounts.length) {
            requestCounts[messageType]++;
        }
        try {
            while (requestBuffer.remaining() > 0) {
                Future f = mChannel.write(requestBuffer);
                try {
                    f.get();
                } catch (InterruptedException | ExecutionException e) {
                    e.printStackTrace();
                }
            }

            ByteBuffer typeAndSize = ByteBuffer.allocate(8);
            Future typeAndSizeRead = mChannel.read(typeAndSize);
            typeAndSizeRead.get();
            typeAndSize.flip();

            int[] typeAndSizeInt = MessageUtility.parseTypeAndLength(typeAndSize);
            int type = typeAndSizeInt[0];
            int size = typeAndSizeInt[1];

            ByteBuffer responseBuffer = ByteBuffer.allocate(size);
            while (responseBuffer.remaining() > 0) {
                Future rf = mChannel.read(responseBuffer);
                rf.get();
            }
            responseBuffer.flip();

            if (type == messageType) {
                responseBytes = new byte[size];
                responseBuffer.get(responseBytes);
            } else {
                System.out.println("client get wrong when receive response from server!");
            }
        } catch (Exception e) {
            try {
                mChannel.close();
            } catch (IOException e1) {}
        }
        return responseBytes;
    }

    // =========================
    // ここから下は実験用ユーティリティ
    // =========================

    /**
     * 事前生成した .bin を読み込み、BLOCK_DATA_LEN に合わせて padding/truncate する。
     */
    public static byte[] loadBinAsBlockData(String path) throws IOException {
        byte[] out = new byte[Configs.BLOCK_DATA_LEN];
        Arrays.fill(out, (byte) 0);

        try (DataInputStream in = new DataInputStream(new BufferedInputStream(new FileInputStream(path)))) {
            // 期待: float * 348 を little-endian で書いているケースが多いので
            // ここでは「生のバイト」を読めばOK（floatとして解釈するのはLSH側）。
            byte[] tmp = in.readAllBytes();
            int n = Math.min(tmp.length, out.length);
            System.arraycopy(tmp, 0, out, 0, n);
        }
        return out;
    }

    private static String headHex(byte[] data, int n) {
        // デバッグ用に先頭バイト列を16進文字列へ変換する。
        StringBuilder sb = new StringBuilder();
        int m = Math.min(n, data.length);
        for (int i = 0; i < m; i++) {
            sb.append(String.format("%02x", data[i]));
            if (i + 1 < m) sb.append(" ");
        }
        return sb.toString();
    }

    private static float[] firstFloatsLittleEndian(byte[] data, int k) {
        // .binの内容確認用に、先頭のfloat値だけを復元する。
        int need = Math.min(k, data.length / 4);
        float[] f = new float[need];
        ByteBuffer bb = ByteBuffer.wrap(data).order(ByteOrder.LITTLE_ENDIAN);
        for (int i = 0; i < need; i++) f[i] = bb.getFloat();
        return f;
    }

    private static double nanosToMillis(long nanos) {
        return nanos / 1_000_000.0;
    }

    private static double medianMillis(long[] sortedNanos) {
        int n = sortedNanos.length;
        if ((n & 1) == 1) {
            return nanosToMillis(sortedNanos[n / 2]);
        }
        return nanosToMillis(sortedNanos[n / 2 - 1] + sortedNanos[n / 2]) / 2.0;
    }

    private static double percentileMillis(long[] sortedNanos, double percentile) {
        int index = (int) Math.ceil(percentile * sortedNanos.length) - 1;
        index = Math.max(0, Math.min(index, sortedNanos.length - 1));
        return nanosToMillis(sortedNanos[index]);
    }

	 /**
	  * 実験 main:
	 * 1) data/0.bin～data/23.bin を ORAMへWRITE
	  * 2) ランダムにREADし、LSHでnewLeaf更新ログを見る
	  */
    public static void main(String[] args) {
        boolean useLsh = true;
        boolean useCache = true;
        String experimentMode = "LSH_CACHE";
        if (args.length > 0) {
            String mode = args[0].trim().toLowerCase();
            switch (mode) {
                case "baseline-cache":
                case "baseline":
                case "normal":
                case "random":
                    useLsh = false;
                    useCache = true;
                    experimentMode = "BASELINE_CACHE";
                    break;
                case "baseline-no-cache":
                    useLsh = false;
                    useCache = false;
                    experimentMode = "BASELINE_NO_CACHE";
                    break;
                case "lsh-cache":
                case "lsh":
                    useLsh = true;
                    useCache = true;
                    experimentMode = "LSH_CACHE";
                    break;
                case "lsh-no-cache":
                    useLsh = true;
                    useCache = false;
                    experimentMode = "LSH_NO_CACHE";
                    break;
                default:
                    System.out.println("[ERROR] unknown mode: " + args[0]);
                    System.out.println("Usage: ./run_client.sh "
                            + "{baseline-cache|baseline-no-cache|lsh-cache|lsh-no-cache} [accessSeed]");
                    return;
            }
        }

        // seed未指定時は試行ごとに新しい値を生成する。表示された値を第2引数へ
        // 渡せば、同じアクセス系列を別モードでも再現できる。
        long accessSeed;
        if (args.length > 1) {
            try {
                accessSeed = Long.parseLong(args[1]);
            } catch (NumberFormatException e) {
                System.out.println("[ERROR] accessSeed must be a signed 64-bit integer: " + args[1]);
                System.out.println("Usage: ./run_client.sh "
                        + "{baseline-cache|baseline-no-cache|lsh-cache|lsh-no-cache} [accessSeed]");
                return;
            }
        } else {
            accessSeed = new SecureRandom().nextLong();
        }

        int nBlocks = 24;
        String dataDir = "data"; // 例: data/0.bin
        int readIterations = 100;
        int currentGroup = 0;
        double transitionProbability = 0.20;
        int[][] accessGroups = {
                {0, 1, 2, 3, 4, 5, 6, 7},
                {8, 9, 10, 11, 12, 13, 14, 15},
                {16, 17, 18, 19, 20, 21, 22, 23}
        };
        int[] groupReadCount = new int[accessGroups.length];
        int[] groupStashHitCount = new int[accessGroups.length];
        int transitionCount = 0;
        long[] readLatenciesNs = new long[readIterations];
        long[] hitLatenciesNs = new long[readIterations];
        long[] missLatenciesNs = new long[readIterations];
        int measuredHitCount = 0;
        int measuredMissCount = 0;

        // 詳細ログを捨て、READ処理時間へ端末出力待ちが混ざらないようにする。
        PrintStream resultOut = System.out;
        PrintStream silentOut = new PrintStream(OutputStream.nullOutputStream());
        System.setOut(silentOut);

        Random rand = new Random(accessSeed);
        Client client = new Client(useLsh, useCache);
        client.initServer();
        if (useLsh) {
            client.buildLshLeafClustersAuto(dataDir, nBlocks);
        }
        System.out.println("[EXPERIMENT] mode=" + experimentMode
                + " lsh=" + useLsh
                + " cache=" + useCache
                + " readIterations=" + readIterations
                + " transitionProbability=" + transitionProbability
                + " accessSeed=" + accessSeed);

        // 事前生成 .bin をORAMへWRITEする。WRITE時のleafはランダムに決める。
        for (int i = 0; i < nBlocks; i++) {
            String path = dataDir + "/" + i + ".bin";
            try {
                byte[] blk = loadBinAsBlockData(path);
                client.oblivious_access(i, OPERATION.ORAM_ACCESS_WRITE, blk);

            } catch (Exception e) {
                System.err.println("[WRITE] failed to load: " + path);
                e.printStackTrace();
            }
        }


        // LSHの初期WRITEは通常の遅延evictを動かさないため、空の木へ明示的に全ブロックを配置する。
        // 初期配置に失敗した状態でREADを続行するとposition mapとの不整合になるため、例外で中止する。
        if (useLsh) {
            client.finalizeLshInitialPlacement();
        }
        client.resetExperimentState();

        // READ loop: 最初は特定群にアクセスし、一定確率で別の群へ遷移する。
        System.out.println("[GROUP-START] group=" + currentGroup
                + " blocks=" + Arrays.toString(accessGroups[currentGroup]));

        for (int t = 0; t < readIterations; t++) {
            if (rand.nextDouble() < transitionProbability) {
                int oldGroup = currentGroup;
                do {
                    currentGroup = rand.nextInt(accessGroups.length);
                } while (currentGroup == oldGroup);

                System.out.println("[GROUP-TRANSITION] from=" + oldGroup
                        + " to=" + currentGroup
                        + " blocks=" + Arrays.toString(accessGroups[currentGroup]));
                transitionCount++;
            }

            int[] group = accessGroups[currentGroup];
            int blockId = group[rand.nextInt(group.length)];
            byte[] dummy = new byte[Configs.BLOCK_DATA_LEN];

            // ウォームアップを設けず、1回目のREADから処理全体を計測する。
            long readStartNs = System.nanoTime();
            byte[] data = client.oblivious_access(blockId, OPERATION.ORAM_ACCESS_READ, dummy);
            long readLatencyNs = System.nanoTime() - readStartNs;
            readLatenciesNs[t] = readLatencyNs;

            groupReadCount[currentGroup]++;
            if (client.wasLastAccessStashHit()) {
                groupStashHitCount[currentGroup]++;
                hitLatenciesNs[measuredHitCount++] = readLatencyNs;
            } else {
                missLatenciesNs[measuredMissCount++] = readLatencyNs;
            }

            if (data == null) {
                System.err.println("[READ-ERROR] iter=" + t + " block=" + blockId + " data=null");
            }
        }

        client.close();
        silentOut.close();
        System.setOut(resultOut);

        long totalReadNs = 0L;
        for (long latency : readLatenciesNs) totalReadNs += latency;
        long[] sortedReadLatenciesNs = Arrays.copyOf(readLatenciesNs, readLatenciesNs.length);
        Arrays.sort(sortedReadLatenciesNs);

        resultOut.println("[SUMMARY] mode=" + experimentMode
                + " lsh=" + useLsh
                + " cache=" + useCache
                + " accessSeed=" + accessSeed);
        resultOut.println("[SUMMARY] totalReads=" + client.getReadCount()
                + " stashHits=" + client.getStashHitCount()
                + " serverReads=" + client.getServerReadCount()
                + " stashHitRate=" + String.format(java.util.Locale.ROOT, "%.4f",
                        client.getReadCount() == 0 ? 0.0
                                : (double) client.getStashHitCount() / client.getReadCount())
                + " transitions=" + transitionCount);
        resultOut.println("[LATENCY] scope=readOnly warmupReads=0 measuredReads=" + readIterations
                + " totalMs=" + String.format(java.util.Locale.ROOT, "%.3f", nanosToMillis(totalReadNs))
                + " meanMs=" + String.format(java.util.Locale.ROOT, "%.3f",
                        nanosToMillis(totalReadNs) / readIterations)
                + " medianMs=" + String.format(java.util.Locale.ROOT, "%.3f",
                        medianMillis(sortedReadLatenciesNs))
                + " p95Ms=" + String.format(java.util.Locale.ROOT, "%.3f",
                        percentileMillis(sortedReadLatenciesNs, 0.95))
                + " p99Ms=" + String.format(java.util.Locale.ROOT, "%.3f",
                        percentileMillis(sortedReadLatenciesNs, 0.99)));

        if (measuredHitCount > 0) {
            long hitTotalNs = 0L;
            for (int i = 0; i < measuredHitCount; i++) hitTotalNs += hitLatenciesNs[i];
            resultOut.println("[LATENCY-HIT] reads=" + measuredHitCount
                    + " meanMs=" + String.format(java.util.Locale.ROOT, "%.3f",
                            nanosToMillis(hitTotalNs) / measuredHitCount));
        }
        if (measuredMissCount > 0) {
            long missTotalNs = 0L;
            for (int i = 0; i < measuredMissCount; i++) missTotalNs += missLatenciesNs[i];
            resultOut.println("[LATENCY-MISS] reads=" + measuredMissCount
                    + " meanMs=" + String.format(java.util.Locale.ROOT, "%.3f",
                            nanosToMillis(missTotalNs) / measuredMissCount));
        }

        if (useLsh) {
            long measuredPhaseNs = client.getPrefetchReadNanos()
                    + client.getLeafAssignmentNanos()
                    + client.getDelayedEvictNanos()
                    + client.getRefreshCheckNanos();
            long otherNs = Math.max(0L, totalReadNs - measuredPhaseNs);
            resultOut.println("[LSH-PHASE] prefetchTotalMs="
                    + String.format(java.util.Locale.ROOT, "%.3f",
                            nanosToMillis(client.getPrefetchReadNanos()))
                    + " prefetchMeanMs="
                    + String.format(java.util.Locale.ROOT, "%.3f",
                            client.getServerReadCount() == 0 ? 0.0
                                    : nanosToMillis(client.getPrefetchReadNanos()) / client.getServerReadCount())
                    + " leafAssignmentTotalMs="
                    + String.format(java.util.Locale.ROOT, "%.3f",
                            nanosToMillis(client.getLeafAssignmentNanos()))
                    + " delayedEvictTotalMs="
                    + String.format(java.util.Locale.ROOT, "%.3f",
                            nanosToMillis(client.getDelayedEvictNanos()))
                    + " refreshTotalMs="
                    + String.format(java.util.Locale.ROOT, "%.3f",
                            nanosToMillis(client.getRefreshCheckNanos()))
                    + " otherMs="
                    + String.format(java.util.Locale.ROOT, "%.3f", nanosToMillis(otherNs)));
            resultOut.println("[LSH-MAINTENANCE] singleEvictAttempts=" + client.getSingleEvictAttempts()
                    + " singleEvictSuccesses=" + client.getSingleEvictSuccesses()
                    + " bucketRefreshAttempts=" + client.getBucketRefreshAttempts()
                    + " bucketRefreshSuccesses=" + client.getBucketRefreshSuccesses()
                    + " fallbackPathEvicts=" + client.getFallbackEvictCount());
            resultOut.println("[LSH-REQUESTS] getMeta="
                    + client.getRequestCount(MessageUtility.ORAM_GETMETA)
                    + " readBlock=" + client.getRequestCount(MessageUtility.ORAM_READBLOCK)
                    + " prefetchRead=" + client.getRequestCount(MessageUtility.ORAM_READBLOCKS_PREFETCH)
                    + " readBucket=" + client.getRequestCount(MessageUtility.ORAM_READBUCKET)
                    + " writeBucket=" + client.getRequestCount(MessageUtility.ORAM_WRITEBUCKET));
        }

        for (int groupId = 0; groupId < accessGroups.length; groupId++) {
            double groupHitRate = groupReadCount[groupId] == 0 ? 0.0
                    : (double) groupStashHitCount[groupId] / groupReadCount[groupId];
            resultOut.println("[SUMMARY-GROUP] group=" + groupId
                    + " blocks=" + Arrays.toString(accessGroups[groupId])
                    + " reads=" + groupReadCount[groupId]
                    + " stashHits=" + groupStashHitCount[groupId]
                    + " stashHitRate=" + String.format(java.util.Locale.ROOT, "%.4f", groupHitRate));
        }
    }
}
