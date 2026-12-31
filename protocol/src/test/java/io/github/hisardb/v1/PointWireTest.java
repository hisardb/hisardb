package io.github.hisardb.v1;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.grpc.MethodDescriptor.MethodType;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;

class PointWireTest {
    private static final HexFormat HEX = HexFormat.of();
    private static final ByteString KEY = ByteString.copyFrom(HEX.parseHex("00ff"));
    private static final ByteString VALUE = ByteString.copyFrom(HEX.parseHex("80fe00"));

    @Test
    void putDistinguishesOmittedFromPresentEmptyValue() throws Exception {
        var omitted = PutRequest.newBuilder().setKey(KEY).build();
        var empty = omitted.toBuilder().setValue(ByteString.EMPTY).build();

        assertArrayEquals(HEX.parseHex("0a0200ff"), omitted.toByteArray());
        assertArrayEquals(HEX.parseHex("0a0200ff1200"), empty.toByteArray());
        assertFalse(PutRequest.parseFrom(omitted.toByteArray()).hasValue());

        var decoded = PutRequest.parseFrom(empty.toByteArray());
        assertTrue(decoded.hasValue());
        assertTrue(decoded.getValue().isEmpty());
    }

    @Test
    void putGrpcMarshallerPreservesBinaryFields() throws IOException {
        var incarnation = ByteString.copyFrom(HEX.parseHex("ff009b6fa72149c3a2057812b978887a"));
        var mutationId = ByteString.copyFrom(HEX.parseHex("017f22e279b07cc398c4dc0c0c07398f"));
        var request = PutRequest.newBuilder()
                .setKey(KEY)
                .setValue(VALUE)
                .setClusterIncarnation(incarnation)
                .setMutationId(mutationId)
                .build();

        var marshaller = PointServiceGrpc.getPutMethod().getRequestMarshaller();
        try (var encoded = marshaller.stream(request)) {
            assertEquals(request, marshaller.parse(new ByteArrayInputStream(encoded.readAllBytes())));
        }
    }

    @Test
    void getDistinguishesEmptyMissingAndUnsetResults() throws Exception {
        var empty = GetResponse.newBuilder().setValue(ByteString.EMPTY).build();
        var missing = GetResponse.newBuilder().setMissing(GetResponse.Missing.getDefaultInstance()).build();
        var unset = GetResponse.getDefaultInstance();

        assertArrayEquals(HEX.parseHex("0a00"), empty.toByteArray());
        assertArrayEquals(HEX.parseHex("1200"), missing.toByteArray());
        assertArrayEquals(new byte[0], unset.toByteArray());

        var decoded = GetResponse.parseFrom(empty.toByteArray());
        assertEquals(GetResponse.ResultCase.VALUE, decoded.getResultCase());
        assertTrue(decoded.getValue().isEmpty());
        assertEquals(GetResponse.ResultCase.MISSING,
                GetResponse.parseFrom(missing.toByteArray()).getResultCase());
        assertEquals(GetResponse.ResultCase.RESULT_NOT_SET,
                GetResponse.parseFrom(unset.toByteArray()).getResultCase());
    }

    @Test
    void getUnknownFieldDoesNotDecodeAsMissing() throws Exception {
        var decoded = GetResponse.parseFrom(HEX.parseHex("1a00"));
        assertEquals(GetResponse.ResultCase.RESULT_NOT_SET, decoded.getResultCase());
        assertTrue(decoded.getUnknownFields().hasField(3));
    }

    @Test
    void getGrpcMarshallerPreservesBinaryValue() throws IOException {
        var response = GetResponse.newBuilder().setValue(VALUE).build();
        var marshaller = PointServiceGrpc.getGetMethod().getResponseMarshaller();
        try (var encoded = marshaller.stream(response)) {
            assertEquals(response, marshaller.parse(new ByteArrayInputStream(encoded.readAllBytes())));
        }
    }

    @Test
    void serviceExposesUnaryMethodsOnly() {
        var methods = PointServiceGrpc.getServiceDescriptor().getMethods();
        assertEquals(List.of("hisardb.v1.PointService/CloseScan", "hisardb.v1.PointService/Delete",
                        "hisardb.v1.PointService/Get", "hisardb.v1.PointService/OpenScan",
                        "hisardb.v1.PointService/Put", "hisardb.v1.PointService/RenewScan",
                        "hisardb.v1.PointService/Scan"),
                methods.stream().map(method -> method.getFullMethodName()).sorted().toList());
        assertTrue(methods.stream().allMatch(method -> method.getType() == MethodType.UNARY));
    }

    @Test
    void requestsNameTheirCollectionAndGroup() throws Exception {
        var first = PutRequest.newBuilder().setCollection(VALUE).setPartition(ByteString.EMPTY).setGroup(0).build();
        assertArrayEquals(HEX.parseHex("320380fe003a004000"), first.toByteArray());
        assertTrue(PutRequest.parseFrom(first.toByteArray()).hasGroup(), "group 0 is not the same as none");
        assertFalse(PutRequest.getDefaultInstance().hasPartition());
        assertArrayEquals(HEX.parseHex("0a0200ff1a0380fe0040808004"), GetRequest.newBuilder().setKey(KEY)
                .setClusterIncarnation(VALUE).setGroup(65_536).build().toByteArray());
        assertArrayEquals(HEX.parseHex("320380fe003a0200ff4001"), DeleteRequest.newBuilder().setCollection(VALUE)
                .setPartition(KEY).setGroup(1).build().toByteArray());
    }

    @Test
    void collectionsHaveOneStrategyAndUnaryMethods() throws Exception {
        var methods = CollectionServiceGrpc.getServiceDescriptor().getMethods();
        assertEquals(List.of("CreateCollection", "DescribeCollection", "ListCollections"),
                methods.stream().map(method -> method.getBareMethodName()).sorted().toList());
        assertTrue(methods.stream().allMatch(method -> method.getType() == MethodType.UNARY));
        var single = Collection.newBuilder().setId(VALUE).setName("c").setOrdered(OrderedRanges.newBuilder().addGroups(0))
                .build();
        assertArrayEquals(HEX.parseHex("0a0380fe00120163" + "1a03120100"), single.toByteArray());
        assertArrayEquals(HEX.parseHex("2200"), Collection.newBuilder().setHashed(HashedPartitions.getDefaultInstance())
                .build().toByteArray());
        assertEquals(Collection.StrategyCase.STRATEGY_NOT_SET, Collection.getDefaultInstance().getStrategyCase());
    }

    @Test
    void scanStartDistinguishesUnsetFromPresentEmptyBounds() throws Exception {
        var unbounded = ScanStart.newBuilder().setLimit(1024).build();
        var bounded = ScanStart.newBuilder().setLower(KEY).setUpper(ByteString.EMPTY).setLimit(1).build();

        assertArrayEquals(HEX.parseHex("188008"), unbounded.toByteArray());
        assertArrayEquals(HEX.parseHex("0a0200ff12001801"), bounded.toByteArray());
        var decoded = ScanStart.parseFrom(unbounded.toByteArray());
        assertFalse(decoded.hasLower());
        assertFalse(decoded.hasUpper());
        var present = ScanStart.parseFrom(bounded.toByteArray());
        assertTrue(present.hasLower());
        assertTrue(present.hasUpper());
        assertTrue(present.getUpper().isEmpty());
    }

    @Test
    void scanRequestSetsOnePositionAndAnUnsetPositionIsVisible() throws Exception {
        var start = ScanRequest.newBuilder().setStart(ScanStart.newBuilder().setLimit(1)).build();
        var continuation = ScanRequest.newBuilder().setContinuation(VALUE).build();

        assertArrayEquals(HEX.parseHex("0a021801"), start.toByteArray());
        assertArrayEquals(HEX.parseHex("120380fe00"), continuation.toByteArray());
        assertEquals(ScanRequest.PositionCase.START, ScanRequest.parseFrom(start.toByteArray()).getPositionCase());
        assertEquals(ScanRequest.PositionCase.CONTINUATION,
                ScanRequest.parseFrom(continuation.toByteArray()).getPositionCase());
        assertEquals(ScanRequest.PositionCase.POSITION_NOT_SET,
                ScanRequest.parseFrom(new byte[0]).getPositionCase());
    }

    @Test
    void scanResponseMarksTheLastPageByAnUnsetContinuation() throws Exception {
        var row = ScanRow.newBuilder().setKey(KEY).setValue(ByteString.EMPTY).build();
        var last = ScanResponse.newBuilder().addRows(row).build();
        var more = last.toBuilder().setContinuation(VALUE).build();

        assertArrayEquals(HEX.parseHex("0a040a0200ff"), last.toByteArray());
        assertFalse(ScanResponse.parseFrom(last.toByteArray()).hasContinuation());
        assertTrue(ScanResponse.parseFrom(more.toByteArray()).hasContinuation());
        assertTrue(ScanResponse.parseFrom(new byte[0]).getRowsList().isEmpty());

        var marshaller = PointServiceGrpc.getScanMethod().getResponseMarshaller();
        try (var encoded = marshaller.stream(more)) {
            assertEquals(more, marshaller.parse(new ByteArrayInputStream(encoded.readAllBytes())));
        }
    }
}
