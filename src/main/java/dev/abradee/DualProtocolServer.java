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
import dev.abradee.Service.AuthService;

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
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import io.netty.util.AttributeKey;
import io.netty.util.concurrent.GlobalEventExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class DualProtocolServer {

    private final ServerConfig config;
    private final AuthService authService;
    private static final Logger log = LoggerFactory.getLogger(DualProtocolServer.class);

    private static final Map<Long, InetSocketAddress> udpPlayerMap = new ConcurrentHashMap<>();
    private static final Map<Long, Channel> tcpPlayerMap = new ConcurrentHashMap<>();
    private static final ChannelGroup tcpChannels = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE);
    private static final boolean verboseLogger = true;

    private static final AttributeKey<Long> PLAYER_ID = AttributeKey.valueOf("playerId");
    private static final AttributeKey<Boolean> AUTHENTICATED = AttributeKey.valueOf("authenticated");

    public DualProtocolServer(ServerConfig config) {
        this.config = config;
        this.authService = new AuthService();
    }

    public void start() throws InterruptedException {
        log.info("Initiating server...");
        log.info("Verbose logger is set to {}", verboseLogger);
        EventLoopGroup group = new NioEventLoopGroup();
        TcpConnectionLimitHandler tcpLimitHandler = new TcpConnectionLimitHandler(config.getMaxConnections());
        UdpSessionLimitHandler udpLimitHandler = new UdpSessionLimitHandler(config.getMaxConnections(), 30_000);

        try {
            log.info("Launching TCP Server...");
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
                                    // Decodes frames with a 2-byte length prefix (max 4KB frame)
                                    new LengthFieldBasedFrameDecoder(4096, 0, 2, 0, 2),
                                    new LengthFieldPrepender(2),
                                    new TcpActionHandler(authService)
                            );
                        }
                    });

            ChannelFuture tcpFuture = tcpBootstrap.bind(config.getTcpPort()).sync();
            log.info("[TCP] Server running on port {}", config.getTcpPort());

            log.info("Launching UDP Server...");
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
            log.info("[UDP] Server running on port {}", config.getUdpPort());

            Channel tcpChannel = tcpFuture.channel();
            Channel udpChannel = udpFuture.channel();

            // If either server channel closes, close the other so shutdown doesn't hang
            tcpChannel.closeFuture().addListener(f -> udpChannel.close());
            udpChannel.closeFuture().addListener(f -> tcpChannel.close());

            tcpChannel.closeFuture().sync();
            udpChannel.closeFuture().sync();

        } finally {
            group.shutdownGracefully();
        }
    }

    private static class TcpActionHandler extends SimpleChannelInboundHandler<ByteBuf> {

        private final AuthService authService;

        public TcpActionHandler(AuthService authService) {
            this.authService = authService;
        }

        @Override
        public void channelActive(ChannelHandlerContext ctx) {
            ctx.channel().attr(AUTHENTICATED).set(false);
            log.info("[TCP] Client connected: {}", ctx.channel().remoteAddress());
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            tcpChannels.remove(ctx.channel());
            Long playerId = ctx.channel().attr(PLAYER_ID).get();

            if (playerId != null) {
                // Only remove the mapping if THIS channel is still the active session for playerId
                boolean removed = tcpPlayerMap.remove(playerId, ctx.channel());
                if (removed) {
                    udpPlayerMap.remove(playerId);
                    log.info("[TCP] Disconnected: Player {}", playerId);

                    ByteBuf disconnectPacket = ctx.alloc().buffer(5);
                    try {
                        disconnectPacket.writeByte(3);
                        disconnectPacket.writeIntLE(playerId.intValue());

                        for (Channel channel : tcpChannels) {
                            if (channel.isActive()) {
                                channel.writeAndFlush(disconnectPacket.retainedDuplicate());
                            }
                        }
                    } finally {
                        disconnectPacket.release();
                    }
                }
            } else {
                log.info("[TCP] Disconnected unauthenticated client: {}", ctx.channel().remoteAddress());
            }
        }

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, ByteBuf buf) {
            if (buf.readableBytes() < 1) return;

            int startIndex = buf.readerIndex();
            int opcode = buf.readUnsignedByte();
            Boolean isAuthenticated = ctx.channel().attr(AUTHENTICATED).get();

            if (opcode == 0) {
                // Reject re-authentication attempts on an already authenticated channel
                if (Boolean.TRUE.equals(isAuthenticated)) {
                    log.warn("[TCP] Duplicate auth packet from player {}. Closing connection.", ctx.channel().attr(PLAYER_ID).get());
                    ctx.close();
                    return;
                }

                int tokenLength = buf.readableBytes();
                if (tokenLength == 0) {
                    log.warn("[TCP] Received empty JWT from {}", ctx.channel().remoteAddress());
                    ctx.close();
                    return;
                }

                String jwt = buf.toString(buf.readerIndex(), tokenLength, StandardCharsets.UTF_8);
                long playerId = authService.authenticate(jwt);

                if (playerId == -1) {
                    log.warn("[TCP] Authentication failed for {}", ctx.channel().remoteAddress());
                    ctx.close();
                    return;
                }

                // Kick any existing session for this playerId cleanly
                Channel existing = tcpPlayerMap.put(playerId, ctx.channel());
                if (existing != null && existing != ctx.channel()) {
                    log.info("[TCP] Replacing existing session for Player {}", playerId);
                    existing.close();
                    udpPlayerMap.remove(playerId);
                }

                ctx.channel().attr(AUTHENTICATED).set(true);
                ctx.channel().attr(PLAYER_ID).set(playerId);
                tcpChannels.add(ctx.channel());

                log.info("[TCP] Authentication successful: {} (Assigned ID: {})", ctx.channel().remoteAddress(), playerId);

                ByteBuf welcomePacket = ctx.alloc().buffer(5);
                welcomePacket.writeByte(0);
                welcomePacket.writeIntLE((int) playerId);
                ctx.writeAndFlush(welcomePacket);
                return;
            }

            // Reject all non-Opcode-0 packets until authenticated
            if (!Boolean.TRUE.equals(isAuthenticated)) {
                log.warn("[TCP] Unauthorized packet received from {}. Closing connection.", ctx.channel().remoteAddress());
                ctx.close();
                return;
            }

            if (opcode == 2) {
                if (buf.readableBytes() < 6) return;

                long playerId = buf.readUnsignedIntLE();
                int actionId = buf.readUnsignedShortLE();

                Long expectedPlayerId = ctx.channel().attr(PLAYER_ID).get();
                if (expectedPlayerId == null || playerId != expectedPlayerId) {
                    log.warn("[TCP] Player ID mismatch: packet={}, session={}", playerId, expectedPlayerId);
                    ctx.close();
                    return;
                }

                if (verboseLogger) {
                    log.info("[TCP] ID: {} Action: {}", playerId, actionId);
                }

                buf.readerIndex(startIndex);
                for (Channel channel : tcpChannels) {
                    if (channel != ctx.channel() && channel.isActive()) {
                        channel.writeAndFlush(buf.retainedDuplicate());
                    }
                }
            } else {
                log.warn("[TCP] Unknown opcode {} from player {}", opcode, ctx.channel().attr(PLAYER_ID).get());
                ctx.close();
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            log.error("[TCP] Exception caught", cause);
            ctx.close();
        }
    }

    private static class UdpMovementHandler extends SimpleChannelInboundHandler<DatagramPacket> {

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, DatagramPacket packet) {
            ByteBuf content = packet.content();
            if (content.readableBytes() != 33) return;

            int startIndex = content.readerIndex();
            int opcode = content.readUnsignedByte();
            if (opcode != 1) return;

            long playerId = content.readUnsignedIntLE();

            if (!tcpPlayerMap.containsKey(playerId)) {
                return;
            }

            // Verify/bind sender address BEFORE trusting or acting on packet contents
            InetSocketAddress sender = packet.sender();
            InetSocketAddress boundAddress = udpPlayerMap.putIfAbsent(playerId, sender);
            if (boundAddress != null && !boundAddress.equals(sender)) {
                return;
            }

            float x = Float.intBitsToFloat(content.readIntLE());
            float y = Float.intBitsToFloat(content.readIntLE());
            float z = Float.intBitsToFloat(content.readIntLE());
            float pitch = Float.intBitsToFloat(content.readIntLE());
            float yaw = Float.intBitsToFloat(content.readIntLE());
            float velocity = Float.intBitsToFloat(content.readIntLE());
            float health = Float.intBitsToFloat(content.readIntLE());

            if (verboseLogger) {
                log.info("[UDP] ID: {} X: {} Y: {} Z: {} Pitch: {} Yaw: {} Velocity: {} Health: {}",
                        playerId, x, y, z, pitch, yaw, velocity, health);
            }

            if (!Float.isFinite(x) || !Float.isFinite(y) || !Float.isFinite(z) ||
                    !Float.isFinite(pitch) || !Float.isFinite(yaw) ||
                    !Float.isFinite(velocity) || !Float.isFinite(health)) {
                return;
            }

            if (health < 0.0f || health > 100.0f) {
                udpPlayerMap.remove(playerId, sender);
                Channel tcpChannel = tcpPlayerMap.remove(playerId);
                if (tcpChannel != null && tcpChannel.isActive()) {
                    tcpChannel.close();
                    log.warn("[TCP] Player with ID {} has been kicked due to invalid health. ({})", playerId, health);
                }
                return;
            }

            content.readerIndex(startIndex);
            boolean wroteAny = false;
            for (InetSocketAddress target : udpPlayerMap.values()) {
                if (!target.equals(sender)) {
                    ctx.write(new DatagramPacket(content.retainedDuplicate(), target));
                    wroteAny = true;
                }
            }
            if (wroteAny) {
                ctx.flush();
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            log.error("[UDP] Exception caught", cause);
        }
    }

    public static void main(String[] args) throws InterruptedException {
        ServerConfig config = ServerConfig.load("config.yml");
        new DualProtocolServer(config).start();
    }
}