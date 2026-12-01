using consumer;
using MassTransit;
using MassTransit.Testing;
using Microsoft.Extensions.DependencyInjection;
using Models;
using producer;

namespace Tests;

public class MessageQueueTests
{
    [Fact]
    public async Task Publisher_should_send_message_to_queue()
    {
        await using var provider = new ServiceCollection()
            .AddMassTransitTestHarness(x =>
            {
                x.UsingInMemory((context, cfg) =>
                {
                    cfg.ReceiveEndpoint("my-queue", e => e.Consumer<MyConsumer>());
                });
            })
            .BuildServiceProvider(true);

        var harness = await provider.StartTestHarness();

        var publisher = new MyPublisher(harness.Bus);
        await publisher.Publish("test content");

        var message = await harness.Consumed.SelectAsync<MyMessage>().FirstOrDefault();

        Assert.NotNull(message);
        Assert.Equal("test content", message.Context.Message.Content);
    }

    [Fact]
    public async Task Publisher_should_send_multiple_messages()
    {
        await using var provider = new ServiceCollection()
            .AddMassTransitTestHarness(x =>
            {
                x.UsingInMemory((context, cfg) =>
                {
                    cfg.ReceiveEndpoint("my-queue", e => e.Consumer<MyConsumer>());
                });
            })
            .BuildServiceProvider(true);

        var harness = await provider.StartTestHarness();

        var publisher = new MyPublisher(harness.Bus);
        for (var i = 0; i < 5; i++)
            await publisher.Publish($"message {i}");

        var count = await harness.Consumed.SelectAsync<MyMessage>().Count();
        Assert.Equal(5, count);
    }

    [Fact]
    public async Task Message_not_consumed_without_receive_endpoint()
    {
        await using var provider = new ServiceCollection()
            .AddMassTransitTestHarness(x => { })
            .BuildServiceProvider(true);

        var harness = await provider.StartTestHarness();

        var publisher = new MyPublisher(harness.Bus);
        await publisher.Publish("unhandled message");

        var message = await harness.Consumed.SelectAsync<MyMessage>().FirstOrDefault();

        Assert.Null(message);
    }
}