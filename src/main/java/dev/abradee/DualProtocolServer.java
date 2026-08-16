package dev.abradee;

import dev.abradee.Handlers.TcpConnectionLimitHandler;
import dev.abradee.Handlers.UdpSessionLimitHandler;
import io.netty.bootstrap.Bootstrap;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.*;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.DatagramPacket;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioDatagramChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.FixedLengthFrameDecoder;
import io.netty.util.concurrent.GlobalEventExecutor;

import java.net.InetSocketAddress;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class DualProtocolServer {

    private final ServerConfig config;

    // Map for UDP source-address pinning (Player ID -> Remote Socket Address)
    private static final Map<Long, InetSocketAddress> udpPlayerMap = new ConcurrentHashMap<>();

    // Group to keep track of all active TCP channels for broadcasting
    private static final ChannelGroup tcpChannels = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE);

    public DualProtocolServer(ServerConfig config) {
        this.config = config;
    }

    public void start() throws InterruptedException {
        EventLoopGroup group = new NioEventLoopGroup();

        TcpConnectionLimitHandler tcpLimitHandler = new TcpConnectionLimitHandler(config.getMaxConnections());
        UdpSessionLimitHandler udpLimitHandler = new UdpSessionLimitHandler(config.getMaxConnections(), 30_000);

        try {
            // --- TCP Server Setup (Actions - Opcode 0x02, 7 bytes) ---
            ServerBootstrap tcpBootstrap = new ServerBootstrap();
            tcpBootstrap.group(group)
                    .channel(NioServerSocketChannel.class)
                    .option(ChannelOption.SO_BACKLOG, config.getMaxConnections())
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) {
                            ChannelPipeline p = ch.pipeline();
                            p.addLast(tcpLimitHandler);
                            p.addLast(new FixedLengthFrameDecoder(7));
                            p.addLast(new TcpActionHandler());
                        }
                    });

            ChannelFuture tcpFuture = tcpBootstrap.bind(config.getTcpPort()).sync();
            System.out.println("BirdProto TCP Server started on port " + config.getTcpPort());

            // --- UDP Server Setup (Movement - Opcode 0x01, 29 bytes) ---
            Bootstrap udpBootstrap = new Bootstrap();
            udpBootstrap.group(group)
                    .channel(NioDatagramChannel.class)
                    .handler(new ChannelInitializer<NioDatagramChannel>() {
                        @Override
                        protected void initChannel(NioDatagramChannel ch) {
                            ChannelPipeline p = ch.pipeline();
                            p.addLast(udpLimitHandler);
                            p.addLast(new UdpMovementHandler());
                        }
                    });

            ChannelFuture udpFuture = udpBootstrap.bind(config.getUdpPort()).sync();
            System.out.println("BirdProto UDP Server started on port " + config.getUdpPort());

            tcpFuture.channel().closeFuture().sync();
            udpFuture.channel().closeFuture().sync();

        } finally {
            group.shutdownGracefully();
        }
    }

    // --- TCP Action Handler (Opcode 0x02, 7 bytes total) ---
    private static class TcpActionHandler extends SimpleChannelInboundHandler<ByteBuf> {

        @Override
        public void channelActive(ChannelHandlerContext ctx) {
            // Add new connections to our broadcast group
            tcpChannels.add(ctx.channel());
        }

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, ByteBuf buf) {
            if (buf.readableBytes() < 7) {
                return;
            }

            int opcode = buf.readUnsignedByte();
            // Drop connection on unexpected opcode to prevent stream desync
            if (opcode != 2) {
                System.err.println("[TCP] Malformed frame opcode: " + opcode + ". Closing connection.");
                ctx.close();
                return;
            }

            long playerId = buf.readUnsignedIntLE();
            int actionId = buf.readUnsignedShortLE();

            System.out.printf("[TCP Action] Player: %d | Action ID: %d%n", playerId, actionId);

            // --- BROADCAST TO OTHER TCP CLIENTS ---
            // Reset the reader index back to 0 so the whole packet can be sent out
            buf.readerIndex(0);
            for (Channel channel : tcpChannels) {
                if (channel != ctx.channel()) { // Don't echo back to the sender
                    // Use retainedDuplicate() so Netty doesn't release the buffer prematurely
                    channel.writeAndFlush(buf.retainedDuplicate());
                }
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            ctx.close();
        }
    }

    // --- UDP Movement Handler (Opcode 0x01, 29 bytes total) ---
    private static class UdpMovementHandler extends SimpleChannelInboundHandler<DatagramPacket> {
        @Override
        protected void channelRead0(ChannelHandlerContext ctx, DatagramPacket packet) {
            ByteBuf content = packet.content();

            // Drop malformed packets
            if (content.readableBytes() != 29) {
                return;
            }

            int opcode = content.readUnsignedByte();
            if (opcode != 1) {
                return;
            }

            long playerId = content.readUnsignedIntLE();

            float x = Float.intBitsToFloat(content.readIntLE());
            float y = Float.intBitsToFloat(content.readIntLE());
            float z = Float.intBitsToFloat(content.readIntLE());
            float pitch = Float.intBitsToFloat(content.readIntLE());
            float yaw = Float.intBitsToFloat(content.readIntLE());
            float velocity = Float.intBitsToFloat(content.readIntLE());

            // Sanity Check: Reject non-finite floats (NaN / Infinity)
            if (!Float.isFinite(x) || !Float.isFinite(y) || !Float.isFinite(z)
                    || !Float.isFinite(pitch) || !Float.isFinite(yaw) || !Float.isFinite(velocity)) {
                return;
            }

            // Address Pinning: Bind player ID to first seen source address
            InetSocketAddress sender = packet.sender();
            InetSocketAddress boundAddress = udpPlayerMap.putIfAbsent(playerId, sender);
            if (boundAddress != null && !boundAddress.equals(sender)) {
                return; // Ignore spoofed packets claiming another player's ID
            }

            // --- BROADCAST TO OTHER UDP CLIENTS ---
            // Reset reader index to 0 to send the full 29 bytes out
            content.readerIndex(0);
            for (InetSocketAddress target : udpPlayerMap.values()) {
                if (!target.equals(sender)) { // Don't echo back to the sender
                    ctx.write(new DatagramPacket(content.retainedDuplicate(), target));
                }
            }
            // Flush all the datagrams at once for efficiency
            ctx.flush();
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            // Log or ignore non-fatal socket exceptions
        }
    }

    public static void main(String[] args) throws InterruptedException {
        ServerConfig config = ServerConfig.load("config.yml");
        new DualProtocolServer(config).start();
    }
}