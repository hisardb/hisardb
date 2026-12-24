package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.grpc.CallOptions;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.ClientCalls;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.conf.Parameters;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.grpc.server.GrpcServices;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.thirdparty.io.grpc.MethodDescriptor;
import org.apache.ratis.thirdparty.io.grpc.ServerServiceDefinition;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCalls;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Feasibility check for ADR 0003: can a service share the Ratis peer endpoint through the gRPC services customizer,
 * and can a client that uses the project's unshaded gRPC call it? Ratis shades its own gRPC, so the service is built
 * from shaded types around a byte array marshaller and the client uses the same method name.
 */
class RatisPeerServiceHostingIT {
    private static final String SERVICE = "hisardb.test.Echo";
    private static final String METHOD = SERVICE + "/Ping";

    @TempDir
    Path directory;

    @Test
    @Timeout(60)
    void aServiceBuiltFromShadedTypesAnswersAnUnshadedClientOnThePeerPort() throws Exception {
        int port;
        try (var socket = new ServerSocket(0, 0, InetAddress.getByName("127.0.0.1"))) {
            port = socket.getLocalPort();
        }
        var peer = RaftPeer.newBuilder().setId("solo").setAddress("127.0.0.1:" + port).build();
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), List.of(peer));
        var properties = new RaftProperties();
        GrpcConfigKeys.Server.setHost(properties, "127.0.0.1");
        GrpcConfigKeys.Server.setPort(properties, port);
        RaftServerConfigKeys.setStorageDir(properties, List.of(directory.resolve("raft").toFile()));

        var shadedMarshaller = new MethodDescriptor.Marshaller<byte[]>() {
            @Override
            public InputStream stream(byte[] value) {
                return new ByteArrayInputStream(value);
            }

            @Override
            public byte[] parse(InputStream stream) {
                try {
                    return stream.readAllBytes();
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
            }
        };
        var shadedMethod = MethodDescriptor.<byte[], byte[]>newBuilder()
                .setType(MethodDescriptor.MethodType.UNARY).setFullMethodName(METHOD)
                .setRequestMarshaller(shadedMarshaller).setResponseMarshaller(shadedMarshaller).build();
        var definition = ServerServiceDefinition.builder(SERVICE)
                .addMethod(shadedMethod, ServerCalls.asyncUnaryCall((request, observer) -> {
                    observer.onNext(request);
                    observer.onCompleted();
                })).build();
        var invocations = new ArrayList<EnumSet<GrpcServices.Type>>();
        var parameters = new Parameters();
        GrpcConfigKeys.Server.setServicesCustomizer(parameters, (builder, types) -> {
            invocations.add(types);
            return types.contains(GrpcServices.Type.SERVER) ? builder.addService(definition) : builder;
        });
        try (RaftServer server = RaftServer.newBuilder().setServerId(RaftPeerId.valueOf("solo")).setGroup(group)
                .setStateMachineRegistry(id -> new BaseStateMachine() {
                    @Override
                    public void initialize(RaftServer started, org.apache.ratis.protocol.RaftGroupId groupId,
                            org.apache.ratis.server.storage.RaftStorage storage) throws IOException {
                        super.initialize(started, groupId, storage);
                        LogMarks.accept(storage.getStorageDir().getRoot().toPath(), -1);
                    }
                }).setProperties(properties)
                .setParameters(parameters).build()) {
            server.start();
            var channel = ManagedChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();
            try {
                var clientMarshaller = new io.grpc.MethodDescriptor.Marshaller<byte[]>() {
                    @Override
                    public InputStream stream(byte[] value) {
                        return new ByteArrayInputStream(value);
                    }

                    @Override
                    public byte[] parse(InputStream stream) {
                        try {
                            return stream.readAllBytes();
                        } catch (IOException e) {
                            throw new IllegalStateException(e);
                        }
                    }
                };
                var clientMethod = io.grpc.MethodDescriptor.<byte[], byte[]>newBuilder()
                        .setType(io.grpc.MethodDescriptor.MethodType.UNARY).setFullMethodName(METHOD)
                        .setRequestMarshaller(clientMarshaller).setResponseMarshaller(clientMarshaller).build();
                byte[] reply = ClientCalls.blockingUnaryCall(channel, clientMethod,
                        CallOptions.DEFAULT.withDeadlineAfter(10, TimeUnit.SECONDS), new byte[] {1, 2, 3});
                assertArrayEquals(new byte[] {1, 2, 3}, reply);
            } finally {
                channel.shutdownNow();
            }
            System.out.println("Customizer invocations: " + invocations);
            assertTrue(invocations.stream().anyMatch(types -> types.contains(GrpcServices.Type.SERVER)));
        }
    }
}
