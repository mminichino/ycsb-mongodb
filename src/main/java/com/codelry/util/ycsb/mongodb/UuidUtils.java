package com.codelry.util.ycsb.mongodb;

import java.nio.ByteBuffer;
import java.util.UUID;

class UuidUtils {

  public static byte[] asBytes(UUID uuid) {
    ByteBuffer bb = ByteBuffer.wrap(new byte[16]);
    bb.putLong(uuid.getMostSignificantBits());
    bb.putLong(uuid.getLeastSignificantBits());
    return bb.array();
  }
}
