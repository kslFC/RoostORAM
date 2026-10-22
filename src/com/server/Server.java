package com.server;
/*
 * read path from storage
 * write path to storage
 */
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousChannelGroup;
import java.nio.channels.AsynchronousServerSocketChannel;
import java.nio.channels.AsynchronousSocketChannel;
import java.nio.channels.CompletionHandler;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

import com.google.common.primitives.Bytes;
import com.google.common.primitives.Ints;
import com.pathoram.*;

public class Server implements ServerInterface {
	
	ServerStorage storage;
	ByteSerializable seria;

	boolean initedServer = false;

	public Server() {
		this.storage = new ServerStorage();
		this.seria = new ByteSerializable();
	}

	public void run() {
		try {
			AsynchronousChannelGroup threadGroup = AsynchronousChannelGroup.withFixedThreadPool(Configs.THREAD_FIXED,
					Executors.defaultThreadFactory());
			AsynchronousServerSocketChannel channel = AsynchronousServerSocketChannel.open(threadGroup)
					.bind(new InetSocketAddress(Configs.SERVER_PORT));
			channel.accept(null, new CompletionHandler<AsynchronousSocketChannel, Void>() {

				@Override
				public void completed(AsynchronousSocketChannel serveClientChannel, Void att) {
					// TODO Auto-generated method stub
					// start listening for other connections
					channel.accept(null, this);
					// start up a new thread to serve this connection
					Runnable serializeProcedure = () -> serveClient(serveClientChannel);
					new Thread(serializeProcedure).start();
				}

				@Override
				public void failed(Throwable arg0, Void arg1) {
					// TODO Auto-generated method stub
				}
			});
		} catch (Exception e) {
			// Keep normal server startup quiet; report failures on stderr.
			e.printStackTrace(System.err);
		}
	}

	@SuppressWarnings("rawtypes")
	public void serveClient(AsynchronousSocketChannel mChannel) {
		try {
			while (true) {
				ByteBuffer messageTypeAndSize = ByteBuffer.allocate(4 + 4);
				Future messageRead = mChannel.read(messageTypeAndSize);
				messageRead.get();
				messageTypeAndSize.flip();
				int[] messageTypeAndSizeInt = MessageUtility.parseTypeAndLength(messageTypeAndSize);
				int type = messageTypeAndSizeInt[0];// message type
				int size = messageTypeAndSizeInt[1];// data size
				messageTypeAndSize = null;

				ByteBuffer message = null;
				if (size != 0) {
					// read rest of the message
					message = ByteBuffer.allocate(size);
					while (message.remaining() > 0) {
						Future entireRead = mChannel.read(message);
						entireRead.get();
					}
					message.flip();
				}

				byte[] serializedResponse = null;// response data
				byte[] responseHeader = null;// response message head

				if (type == MessageUtility.ORAM_INIT) {
					Lock lock = new ReentrantLock();
					lock.lock();
					try {
						if (!initedServer) {
							initServer();
						} else {
							lock.unlock();
							break;
						}
						initedServer = true;
					} catch (Exception e) {
						e.printStackTrace();
					} finally {
						lock.unlock();
					}
					byte[] responseBytes = { 1 };
					serializedResponse = responseBytes;
					responseHeader = MessageUtility.createMessageHeaderBytes(MessageUtility.ORAM_INIT,
							serializedResponse.length);
					responseBytes = null;
				}
				if (type == MessageUtility.ORAM_READPATH) {
					// get path id
					byte[] pathIdBytes = new byte[4];
					message.get(pathIdBytes);
					int pathId = Ints.fromByteArray(pathIdBytes);
					// read path
					byte[] pathBytes = readPath(pathId);
					serializedResponse = pathBytes;
					responseHeader = MessageUtility.createMessageHeaderBytes(MessageUtility.ORAM_READPATH,
							serializedResponse.length);
					pathIdBytes = null;
					pathBytes = null;
				}
				if (type == MessageUtility.ORAM_WRITEPATH) {
					//a path combined by HEIGHT buckets, and a bucket combined by Z blocks,
					//and a block combined by leaf id, index and data array
					int pathByteLen = Configs.HEIGHT * (Configs.BLOCK_DATA_LEN + 4 + 4) * Configs.Z;
					byte[] pathIdBytes = new byte[4];
					byte[] pathBytes = new byte[pathByteLen];
					message.get(pathIdBytes);
					message.get(pathBytes);
					int pathId = Ints.fromByteArray(pathIdBytes);

					//synchronize write back path
					Lock lock = new ReentrantLock();
					lock.lock();
					try {
						writePath(pathId, pathBytes);
					} catch (Exception e) {
						e.printStackTrace();
					} finally {
						lock.unlock();
					}
					byte[] responseBytes = { 1 };
					serializedResponse = responseBytes;
					responseHeader = MessageUtility.createMessageHeaderBytes(MessageUtility.ORAM_WRITEPATH,
							serializedResponse.length);
					pathIdBytes = null;
					pathBytes = null;
				}
				if (type == MessageUtility.ORAM_READBUCKET) {
					byte[] bucketIdBytes = new byte[4];
					message.get(bucketIdBytes);
					int bucketId = Ints.fromByteArray(bucketIdBytes);
					Bucket bucket = storage.get_bucket(bucketId);
					serializedResponse = seria.bucketSerializable(bucket);
					responseHeader = MessageUtility.createMessageHeaderBytes(
							MessageUtility.ORAM_READBUCKET, serializedResponse.length);
				}
				if (type == MessageUtility.ORAM_WRITEBUCKET) {
					int bucketByteLen = (Configs.BLOCK_DATA_LEN + 4 + 4) * Configs.Z;
					byte[] bucketIdBytes = new byte[4];
					byte[] bucketBytes = new byte[bucketByteLen];
					message.get(bucketIdBytes);
					message.get(bucketBytes);
					int bucketId = Ints.fromByteArray(bucketIdBytes);
					Bucket bucket = seria.bucketFromSerializable(bucketBytes);
					Lock lock = new ReentrantLock();
					lock.lock();
					try {
						storage.set_bucket(bucketId, bucket);
					} catch (Exception e) {
						e.printStackTrace();
					} finally {
						lock.unlock();
					}
					serializedResponse = new byte[] { 1 };
					responseHeader = MessageUtility.createMessageHeaderBytes(
							MessageUtility.ORAM_WRITEBUCKET, serializedResponse.length);
				}
				if (type == MessageUtility.ORAM_BATCH_SINGLE_EVICT) {
					serializedResponse = batchSingleEvict(message);
					responseHeader = MessageUtility.createMessageHeaderBytes(
							MessageUtility.ORAM_BATCH_SINGLE_EVICT, serializedResponse.length);
				}
				// send response to client
				ByteBuffer responseMessage = ByteBuffer.wrap(Bytes.concat(responseHeader, serializedResponse));
				while (responseMessage.remaining() > 0) {
					Future responseMessageRead = mChannel.write(responseMessage);
					responseMessageRead.get();
				}
			}
		} catch (Exception e) {
			try {
				mChannel.close();
			} catch (IOException e1) {

			}
		}
	}

	/** Batch delayed block placements; every block stays on its own assigned path. */
	private byte[] batchSingleEvict(ByteBuffer request) throws IOException {
		int candidateCount = request.getInt();
		int seedCount = request.getInt();
		if (candidateCount < 0 || candidateCount > Configs.MAX_SINGLE_EVICT_PER_ACCESS
				|| seedCount < 0 || seedCount > Configs.HEIGHT) {
			throw new IOException("Invalid batch single-evict request counts");
		}

		int bucketByteLen = Configs.Z * (Configs.BLOCK_DATA_LEN + 4 + 4);
		Map<Integer, Bucket> buckets = new LinkedHashMap<Integer, Bucket>();
		Set<Integer> seededBucketIds = new LinkedHashSet<Integer>();
		for (int i = 0; i < seedCount; i++) {
			int bucketId = request.getInt();
			byte[] bucketBytes = new byte[bucketByteLen];
			request.get(bucketBytes);
			buckets.put(bucketId, seria.bucketFromSerializable(bucketBytes));
			seededBucketIds.add(bucketId);
		}

		List<Integer> blockIds = new ArrayList<Integer>(candidateCount);
		List<Integer> leaves = new ArrayList<Integer>(candidateCount);
		List<byte[]> blockData = new ArrayList<byte[]>(candidateCount);
		Set<Integer> pathBucketIds = new LinkedHashSet<Integer>();
		for (int i = 0; i < candidateCount; i++) {
			int blockId = request.getInt();
			int leaf = request.getInt();
			byte[] data = new byte[Configs.BLOCK_DATA_LEN];
			request.get(data);
			if (blockId < 0 || blockId >= Configs.BLOCK_COUNT
					|| leaf < Configs.LEAF_START || leaf >= Configs.BUCKET_COUNT) {
				throw new IOException("Invalid block or leaf in batch single-evict request");
			}
			blockIds.add(blockId);
			leaves.add(leaf);
			blockData.add(data);
			for (int node = leaf; node >= 0; node = (node - 1) >> 1) {
				pathBucketIds.add(node);
				if (node == 0) break;
			}
		}

		int reusedSeeds = 0;
		for (int seedId : seededBucketIds) {
			if (pathBucketIds.contains(seedId)) reusedSeeds++;
		}
		int bucketReads = 0;
		for (int bucketId : pathBucketIds) {
			if (!buckets.containsKey(bucketId)) {
				buckets.put(bucketId, storage.get_bucket(bucketId));
				bucketReads++;
			}
		}

		int successMask = 0;
		Set<Integer> changedBuckets = new LinkedHashSet<Integer>();
		for (int i = 0; i < candidateCount; i++) {
			int blockId = blockIds.get(i);
			int leaf = leaves.get(i);
			int destination = -1;
			for (int node = leaf; node >= 0; node = (node - 1) >> 1) {
				Bucket bucket = buckets.get(node);
				Block availableSlot = null;
				for (Block slot : bucket.getBlocks()) {
					if (slot.getIndex() == blockId) {
						availableSlot = slot;
						break;
					}
					if (availableSlot == null && slot.getIndex() == -1) availableSlot = slot;
				}
				if (availableSlot != null) {
					availableSlot.setLeaf_id(leaf);
					availableSlot.setIndex(blockId);
					availableSlot.setData(blockData.get(i));
					destination = node;
					break;
				}
				if (node == 0) break;
			}
			if (destination >= 0) {
				successMask |= (1 << i);
				changedBuckets.add(destination);
			}
		}

		for (int bucketId : changedBuckets) {
			storage.set_bucket(bucketId, buckets.get(bucketId));
		}
		return ByteBuffer.allocate(16)
				.putInt(successMask)
				.putInt(bucketReads)
				.putInt(reusedSeeds)
				.putInt(changedBuckets.size())
				.array();
	}

	@Override
	public void initServer() {
		// TODO Auto-generated method stub
		// init storage
		for (int i = 0; i < Configs.BUCKET_COUNT; i++) {
			Bucket bkt = new Bucket();
			try {
				storage.set_bucket(i, bkt);
			} catch (IOException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			}
			// System.out.println("init bucket "+i+" successful.");
		}
	}

	@Override
	public byte[] readPath(int pathID) {
		// TODO Auto-generated method stub
		byte[][] path_bytes = new byte[Configs.HEIGHT][];
		int count = 0;
		// get bucket from leaf to root
		for (int pos_run = pathID; pos_run >= 0; pos_run = (pos_run - 1) >> 1) {
			Bucket bucket = new Bucket();
			try {
				bucket = storage.get_bucket(pos_run);
			} catch (IOException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			}
			// every row store a bucket bytes
			path_bytes[count] = seria.bucketSerializable(bucket);
			count++;
			if (pos_run == 0)
				break;
		}
		byte[] returnData = path_bytes[0];
		// all buckets bytes to a byte array
		for (int i = 1; i < Configs.HEIGHT; i++) {
			returnData = Bytes.concat(returnData, path_bytes[i]);
		}
		path_bytes = null;
		return returnData;
	}

	@Override
	public void writePath(int pathID, byte[] pathBytes) {
		// TODO Auto-generated method stub
		int startIndex = 0;
		int bucket_bytes_len = Configs.Z*(Configs.BLOCK_DATA_LEN+4+4);
		for (int pos_run = pathID; pos_run >= 0; pos_run = (pos_run - 1) >> 1) {
			byte[] bucket_bytes = Arrays.copyOfRange(pathBytes, startIndex, startIndex+bucket_bytes_len);
			startIndex += bucket_bytes_len;
			Bucket bucket = seria.bucketFromSerializable(bucket_bytes);
			try {
				storage.set_bucket(pos_run, bucket);
			} catch (IOException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			}
		}
	}
	public static void main(String[] args) {
		// TODO Auto-generated method stub
		Server server = new Server();
		server.run();
	}

}
