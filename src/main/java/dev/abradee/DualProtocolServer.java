/*
Work in progress code
    (c) 2026 abradee
    Under the GPLv3 License
AI Notes:
    This code was partially written with AI help.
    At this point AI will ONLY be used for help, not writing full scripts.
 */

package dev.abradee;

import dev.abradee.Handler.TcpConnectionLimitHandler;
import dev.abradee.Handler.UdpSessionLimitHandler;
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
import io.netty.util.AttributeKey;
import io.netty.util.concurrent.GlobalEventExecutor;

import java.net.InetSocketAddress;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class DualProtocolServer {

    private final ServerConfig config;
    private static final Map<Long, InetSocketAddress> udpPlayerMap = new ConcurrentHashMap<>();
    private static final Map<Long, Channel> tcpPlayerMap = new ConcurrentHashMap<>();
    private static final ChannelGroup tcpChannels = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE);
    private static final boolean verboseLogger = true;

    private static final AttributeKey<Long> PLAYER_ID = AttributeKey.valueOf("playerId");

    public DualProtocolServer(ServerConfig config) {
        this.config = config;
    }

    public void start() throws InterruptedException {
        System.out.println("Initiating server...");
        System.out.println("Verbose logger is" + verboseLogger);
        EventLoopGroup group = new NioEventLoopGroup();
        TcpConnectionLimitHandler tcpLimitHandler = new TcpConnectionLimitHandler(config.getMaxConnections());
        UdpSessionLimitHandler udpLimitHandler = new UdpSessionLimitHandler(config.getMaxConnections(), 30_000);

        try {
            System.out.println("Launching TCP Server...");
            ServerBootstrap tcpBootstrap = new ServerBootstrap();
            tcpBootstrap.group(group)
                    .channel(NioServerSocketChannel.class)
                    .option(ChannelOption.SO_BACKLOG, config.getMaxConnections())
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) {
                            ch.pipeline().addLast(
                                    tcpLimitHandler,
                                    new FixedLengthFrameDecoder(7),
                                    new TcpActionHandler()
                            );
                        }
                    });

            ChannelFuture tcpFuture = tcpBootstrap.bind(config.getTcpPort()).sync();
            System.out.println("[TCP] Server running on port " + config.getTcpPort());

            System.out.println("Launching UDP Server...");
            Bootstrap udpBootstrap = new Bootstrap();
            udpBootstrap.group(group)
                    .channel(NioDatagramChannel.class)
                    .handler(new ChannelInitializer<NioDatagramChannel>() {
                        @Override
                        protected void initChannel(NioDatagramChannel ch) {
                            ch.pipeline().addLast(
                                    udpLimitHandler,
                                    new UdpMovementHandler()
                            );
                        }
                    });

            ChannelFuture udpFuture = udpBootstrap.bind(config.getUdpPort()).sync();
            System.out.println("[UDP] Server running on port " + config.getUdpPort());

            tcpFuture.channel().closeFuture().sync();
            udpFuture.channel().closeFuture().sync();

        } finally {
            group.shutdownGracefully();
        }
    }

    private static class TcpActionHandler extends SimpleChannelInboundHandler<ByteBuf> {

        @Override
        public void channelActive(ChannelHandlerContext ctx) {
            tcpChannels.add(ctx.channel());
            System.out.println("[TCP] Connected: " + ctx.channel().remoteAddress());
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            tcpChannels.remove(ctx.channel());
            Long playerId = ctx.channel().attr(PLAYER_ID).get();

            if (playerId != null) {
                tcpPlayerMap.remove(playerId);
                udpPlayerMap.remove(playerId);
                System.out.println("[TCP] Disconnected: Player " + playerId);

                ByteBuf disconnectPacket = ctx.alloc().buffer(5);
                disconnectPacket.writeByte(3); // this is opcode 3
                disconnectPacket.writeIntLE(playerId.intValue());

                for (Channel channel : tcpChannels) {
                    channel.writeAndFlush(disconnectPacket.retainedDuplicate());
                }
                disconnectPacket.release();
            } else {
                System.out.println("[TCP] Disconnected: " + ctx.channel().remoteAddress());
            }
        }

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, ByteBuf buf) {
            if (buf.readableBytes() < 7) return;

            int opcode = buf.readUnsignedByte();
            if (opcode != 2) {
                ctx.close();
                return;
            }

            long playerId = buf.readUnsignedIntLE();
            int actionId = buf.readUnsignedShortLE();
            if (verboseLogger) {
                System.out.println("[TCP] ID: " + playerId + " Action: " + actionId);
            }

            ctx.channel().attr(PLAYER_ID).setIfAbsent(playerId);
            tcpPlayerMap.putIfAbsent(playerId, ctx.channel());

            buf.readerIndex(0);
            for (Channel channel : tcpChannels) {
                if (channel != ctx.channel()) {
                    channel.writeAndFlush(buf.retainedDuplicate());
                }
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            ctx.close();
        }
    }

    private static class UdpMovementHandler extends SimpleChannelInboundHandler<DatagramPacket> {

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, DatagramPacket packet) {
            ByteBuf content = packet.content();
            if (content.readableBytes() != 33) return;

            int opcode = content.readUnsignedByte();
            if (opcode != 1) return;

            long playerId = content.readUnsignedIntLE();
            float x = Float.intBitsToFloat(content.readIntLE());
            float y = Float.intBitsToFloat(content.readIntLE());
            float z = Float.intBitsToFloat(content.readIntLE());
            float pitch = Float.intBitsToFloat(content.readIntLE());
            float yaw = Float.intBitsToFloat(content.readIntLE());
            float velocity = Float.intBitsToFloat(content.readIntLE());
            float health = Float.intBitsToFloat(content.readIntLE());

            if (verboseLogger) {
                System.out.println("[UDP] ID: " + playerId + " X: " + x + " Y: " + y + " Z: " + z + " Pitch: " + pitch + " Yaw: " + yaw + " Velocity: " + velocity + " Health: " + health);
            }

            if (!Float.isFinite(x) || !Float.isFinite(y) || !Float.isFinite(z) ||
                    !Float.isFinite(pitch) || !Float.isFinite(yaw) ||
                    !Float.isFinite(velocity) || !Float.isFinite(health)) {
                return;
            }

            if (health < 0.0f || health > 100.0f) {
                udpPlayerMap.remove(playerId);
                Channel tcpChannel = tcpPlayerMap.remove(playerId);
                if (tcpChannel != null && tcpChannel.isActive()) {
                    tcpChannel.close();
                    System.out.println("[TCP] Player with ID " + playerId + " has been kicked due to invalid health. (" + health + ")");
                }
                return;
            }

            InetSocketAddress sender = packet.sender();
            InetSocketAddress boundAddress = udpPlayerMap.putIfAbsent(playerId, sender);

            if (boundAddress != null && !boundAddress.equals(sender)) {
                return;
            }

            content.readerIndex(0);
            for (InetSocketAddress target : udpPlayerMap.values()) {
                if (!target.equals(sender)) {
                    ctx.write(new DatagramPacket(content.retainedDuplicate(), target));
                }
            }
            ctx.flush();
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        }
    }

    public static void main(String[] args) throws InterruptedException {
        ServerConfig config = ServerConfig.load("config.yml");
        new DualProtocolServer(config).start();
    }
}