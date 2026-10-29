/*
 * The MIT License
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */
package com.influxdb.v3.client;

import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpFlightProducer;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;

public final class TestUtils {

    private TestUtils() {
        throw new IllegalStateException("Utility class");
    }

    @Nonnull
    public static FlightServer simpleFlightServer(@Nonnull final URI uri,
                                                  @Nonnull final BufferAllocator allocator,
                                                  @Nonnull final NoOpFlightProducer producer) {
        Location location = Location.forGrpcInsecure(uri.getHost(), uri.getPort());
        return FlightServer.builder(allocator, location, producer).build();
    }

    @Nonnull
    public static FlightServer secureFlightServer(@Nonnull final URI uri,
                                                  @Nonnull final BufferAllocator allocator,
                                                  @Nonnull final NoOpFlightProducer producer,
                                                  @Nonnull final String serverCertPath,
                                                  @Nonnull final String serverKeyPath,
                                                  @Nullable final String clientCertPath,
                                                  final boolean isMtls
    ) throws IOException {
        Location location = Location.forGrpcTls(uri.getHost(), uri.getPort());

        var serverBuilder = FlightServer.builder(allocator, location, producer)
                .useTls(new File(serverCertPath), new File(serverKeyPath));

        if (isMtls) {
            if (clientCertPath.endsWith(".p12")) {
                throw new IllegalArgumentException("Client certificate path must be in PEM "
                        + "format likes .pem, .crt, .cert");
            }
            serverBuilder.useMTlsClientVerification(new File(clientCertPath));
        }

        return serverBuilder.build();
    }

    public static NoOpFlightProducer simpleProducer(@Nonnull final VectorSchemaRoot vectorSchemaRoot) {
        return new NoOpFlightProducer() {
            @Override
            public void getStream(final CallContext context,
                                  final Ticket ticket,
                                  final ServerStreamListener listener) {
                listener.start(vectorSchemaRoot);
                if (listener.isReady()) {
                    listener.putNext();
                }
                listener.completed();
            }
        };
    }

    public static VectorSchemaRoot generateVectorSchemaRoot(final int fieldCount, final int rowCount) {
        List<Field> fields = new ArrayList<>();
        for (int i = 0; i < fieldCount; i++) {
            Field field = new Field("field" + i, FieldType.nullable(new ArrowType.Utf8()), null);
            fields.add(field);
        }

        Schema schema = new Schema(fields);
        VectorSchemaRoot vectorSchemaRoot = VectorSchemaRoot.create(schema, new RootAllocator(Long.MAX_VALUE));
        for (Field field : fields) {
            VarCharVector vector = (VarCharVector) vectorSchemaRoot.getVector(field);
            vector.allocateNew(rowCount);
            for (int i = 0; i < rowCount; i++) {
                vector.set(i, "Value".getBytes(StandardCharsets.UTF_8));
            }
        }
        vectorSchemaRoot.setRowCount(rowCount);

        return vectorSchemaRoot;
    }

    public static VectorSchemaRoot generateVectorSchemaRootWithNull() {
        Map<String, String> metadata = new HashMap<>();
        metadata.put("iox::column::type", "iox::column_type::field::string");
        FieldType stringType = new FieldType(true, new ArrowType.Utf8(), null, metadata);
        Field normalField = new Field("normalField", stringType, null);
        Field nullField = new Field("nullField", FieldType.nullable(new ArrowType.Utf8()), null);
        Field nullField1 = new Field(
                "nullField1",
                FieldType.nullable(new ArrowType.Int(64, true)), null
        );

        Schema schema = new Schema(List.of(normalField, nullField, nullField1));
        VectorSchemaRoot vectorSchemaRoot = VectorSchemaRoot.create(schema, new RootAllocator(Long.MAX_VALUE));

        VarCharVector vector = (VarCharVector) vectorSchemaRoot.getVector(normalField);
        vector.allocateNew(1);
        vector.set(0, "Value".getBytes(StandardCharsets.UTF_8));

        vector = (VarCharVector) vectorSchemaRoot.getVector(nullField);
        vector.allocateNew(1);
        vector.setNull(0);

        BigIntVector intVector = (BigIntVector) vectorSchemaRoot.getVector(nullField1);
        intVector.allocateNew(1);
        intVector.setNull(0);

        vectorSchemaRoot.setRowCount(1);
        return vectorSchemaRoot;
    }

    public static int findFreePort() throws IOException {
        ServerSocket s = new ServerSocket(0);
        int port = s.getLocalPort();
        s.close();
        return port;
    }
}

