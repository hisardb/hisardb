package io.github.sefamertkaya.hisardb.v1;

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
    void serviceExposesThreeUnaryMethods() {
        var methods = PointServiceGrpc.getServiceDescriptor().getMethods();
        assertEquals(List.of("hisardb.v1.PointService/Delete", "hisardb.v1.PointService/Get",
                        "hisardb.v1.PointService/Put"),
                methods.stream().map(method -> method.getFullMethodName()).sorted().toList());
        assertTrue(methods.stream().allMatch(method -> method.getType() == MethodType.UNARY));
    }
}
