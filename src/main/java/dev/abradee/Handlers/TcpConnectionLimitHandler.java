package dev.abradee.Handlers;

import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.util.AttributeKey;

import java.util.concurrent.atomic.AtomicInteger;

@ChannelHandler.Sharable
public class TcpConnectionLimitHandler extends ChannelInboundHandlerAdapter {

    private static final AttributeKey<Boolean> ACCEPTED = AttributeKey.valueOf("accepted");
    private final AtomicInteger currentConnections = new AtomicInteger(0);
    private final AtomicInteger maxConnections;

    public TcpConnectionLimitHandler(int maxConnections) {
        this.maxConnections = new AtomicInteger(maxConnections);
    }

    /**
     * Dynamically update the connection limit at runtime.
     */
    public void setMaxConnections(int newMax) {
        this.maxConnections.set(newMax);
    }

    public int getCurrentConnections() {
        return currentConnections.get();
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        if (currentConnections.get() >= maxConnections.get()) {
            // Refuse connection immediately
            ctx.close();
            return;
        }

        currentConnections.incrementAndGet();
        ctx.channel().attr(ACCEPTED).set(true);
        super.channelActive(ctx);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        Boolean accepted = ctx.channel().attr(ACCEPTED).get();
        if (Boolean.TRUE.equals(accepted)) {
            currentConnections.decrementAndGet();
        }
        super.channelInactive(ctx);
    }
}