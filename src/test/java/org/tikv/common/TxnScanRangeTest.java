/*
 * Copyright 2026 TiKV Project Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.tikv.common;

import static com.google.protobuf.ByteString.copyFromUtf8;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.protobuf.ByteString;
import java.io.IOException;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.tikv.common.apiversion.RequestKeyV1TxnCodec;
import org.tikv.common.region.TiRegion;
import org.tikv.common.region.TiStore;
import org.tikv.kvproto.Kvrpcpb.KvPair;
import org.tikv.kvproto.Metapb;
import org.tikv.kvproto.Pdpb;

public class TxnScanRangeTest {
  private static final String LOCAL_ADDR = "127.0.0.1";
  private static final ByteString SPLIT = copyFromUtf8("m");
  private final PDMockServer pd = new PDMockServer();
  private final KVMockServer left = new KVMockServer();
  private final KVMockServer right = new KVMockServer();
  private TiSession session;

  @Before
  public void setup() throws IOException {
    pd.start(1, 0);
    left.start(null, 0);
    right.start(null, 0);
    String pdAddress = LOCAL_ADDR + ":" + pd.getPort();
    pd.addGetMembersListener(
        request ->
            GrpcUtils.makeGetMembersResponse(
                pd.getClusterId(), GrpcUtils.makeMember(1, "http://" + pdAddress)));

    session = TiSession.create(TiConfiguration.createDefault(pdAddress));
    Metapb.Store leftStore = store(1, left.getPort());
    Metapb.Store rightStore = store(2, right.getPort());
    TiRegion leftRegion = region(leftStore, ByteString.EMPTY, SPLIT);
    TiRegion rightRegion = region(rightStore, SPLIT, ByteString.EMPTY);
    left.setRegion(leftRegion);
    right.setRegion(rightRegion);

    ByteString encodedSplit = new RequestKeyV1TxnCodec().encodePdQuery(SPLIT);
    pd.addGetRegionListener(
        request -> {
          boolean inLeft =
              ByteString.unsignedLexicographicalComparator()
                      .compare(request.getRegionKey(), encodedSplit)
                  < 0;
          TiRegion target = inLeft ? leftRegion : rightRegion;
          Metapb.Region.Builder meta = target.getMeta().toBuilder();
          if (inLeft) {
            meta.setEndKey(encodedSplit);
          } else {
            meta.setStartKey(encodedSplit);
          }
          return Pdpb.GetRegionResponse.newBuilder()
              .setRegion(meta)
              .setLeader(target.getLeader())
              .build();
        });
    pd.addGetStoreListener(
        request ->
            Pdpb.GetStoreResponse.newBuilder()
                .setStore(request.getStoreId() == leftStore.getId() ? leftStore : rightStore)
                .build());

    left.put("a", "a");
    left.put("b", "b");
    left.put("c", "c");
    right.put("m", "m");
    right.put("n", "n");
    right.put("o", "o");
    right.put("p", "p");
  }

  @After
  public void tearDown() throws Exception {
    try {
      if (session != null) {
        session.close();
      }
    } finally {
      left.stop();
      right.stop();
      pd.stop();
    }
  }

  private static Metapb.Store store(long id, int port) {
    return Metapb.Store.newBuilder()
        .setId(id)
        .setAddress(LOCAL_ADDR + ":" + port)
        .setState(Metapb.StoreState.Up)
        .setVersion("6.1.0")
        .build();
  }

  private TiRegion region(Metapb.Store store, ByteString start, ByteString end) {
    Metapb.Peer peer =
        Metapb.Peer.newBuilder().setId(store.getId()).setStoreId(store.getId()).build();
    Metapb.Region meta =
        Metapb.Region.newBuilder()
            .setId(store.getId())
            .setRegionEpoch(Metapb.RegionEpoch.newBuilder().setConfVer(1).setVersion(1))
            .setStartKey(start)
            .setEndKey(end)
            .addPeers(peer)
            .build();
    return new TiRegion(
        session.getConf(), meta, peer, meta.getPeersList(), ImmutableList.of(new TiStore(store)));
  }

  private List<String> scan(String start, String end) {
    long version = session.getTimestamp().getVersion();
    return session
        .createKVClient()
        .scan(copyFromUtf8(start), copyFromUtf8(end), version)
        .stream()
        .map(KvPair::getKey)
        .map(ByteString::toStringUtf8)
        .collect(Collectors.toList());
  }

  @Test
  public void pushesExclusiveEndKeyToTiKV() {
    assertEquals(ImmutableList.of("a", "b"), scan("a", "c"));
    assertEquals(copyFromUtf8("c"), left.getLastScanRequest().getEndKey());
    assertNull(right.getLastScanRequest());
  }

  @Test
  public void clipsTheScanToEachRegion() {
    assertEquals(ImmutableList.of("a", "b", "c", "m", "n"), scan("a", "o"));
    assertEquals(SPLIT, left.getLastScanRequest().getEndKey());
    assertEquals(SPLIT, right.getLastScanRequest().getStartKey());
    assertEquals(copyFromUtf8("o"), right.getLastScanRequest().getEndKey());
  }

  @Test
  public void emptyBoundedRangeSendsNoScanRequest() {
    assertTrue(scan("b", "b").isEmpty());
    assertNull(left.getLastScanRequest());
    assertNull(right.getLastScanRequest());
  }
}
