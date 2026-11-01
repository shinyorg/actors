using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Shiny.Actors.Discovery;
using Shiny.Net.Discovery;
using Shiny.Net.HttpServer;
using static Shiny.Actors.Tests.TestHelpers;

namespace Shiny.Actors.Tests;


public class AdvertisementTests
{
    [Fact]
    public async Task The_Server_Is_Advertised_While_It_Listens()
    {
        var mdns = new FakeMdns();
        var services = new ServiceCollection()
            .AddLogging()
            .AddSingleton(new Probe())
            .AddSingleton<IMdnsManager>(mdns)
            .AddShinyActors(actors => actors
                .AdvertiseOverMdns("kitchen", "/peers")
                .ServeOverHttp(
                    expose => expose.Expose<ICounter>(),
                    http => http.Configure((HttpServerOptions o) => o.Port = 0),
                    autoStart: false
                ));

        await using var provider = services.BuildServiceProvider();
        var server = provider.GetRequiredService<HttpServer>();
        var advertisement = provider.GetRequiredService<ActorAdvertisement>();
        Assert.False(advertisement.IsAdvertising);

        await server.StartAsync(Ct);
        var published = await mdns.Published.Task.WaitAsync(TimeSpan.FromSeconds(10), Ct);
        Assert.Equal("kitchen", published.Registration.InstanceName);
        Assert.Equal(new Uri(server.ListenUrl!).Port, published.Registration.Port);
        Assert.Equal("/peers", published.Registration.TxtRecords!["path"]);
        await Eventually(() => Task.FromResult(advertisement.InstanceName), n => n == "kitchen", "the advertisement is visible");

        await server.StopAsync(Ct);
        await published.Disposed.Task.WaitAsync(TimeSpan.FromSeconds(10), Ct);
        await Eventually(() => Task.FromResult(advertisement.IsAdvertising), a => !a, "the advertisement is withdrawn");
    }


    sealed class FakeMdns : IMdnsManager
    {
        public TaskCompletionSource<FakePublication> Published { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<IMdnsPublication> Publish(MdnsServiceRegistration registration, CancellationToken ct)
        {
            var publication = new FakePublication(registration);
            this.Published.TrySetResult(publication);
            return Task.FromResult<IMdnsPublication>(publication);
        }

        public async IAsyncEnumerable<MdnsBrowseResult> Browse(MdnsBrowseConfig config, [EnumeratorCancellation] CancellationToken ct)
        {
            await Task.Delay(Timeout.Infinite, ct);
            yield break;
        }

        public Task<MdnsService?> Resolve(string instanceName, string serviceType, TimeSpan? timeout, CancellationToken ct)
            => Task.FromResult<MdnsService?>(null);
    }


    sealed class FakePublication(MdnsServiceRegistration registration) : IMdnsPublication
    {
        public MdnsServiceRegistration Registration => registration;
        public TaskCompletionSource Disposed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public string InstanceName => registration.InstanceName;
        public string ServiceType => registration.ServiceType;
        public string Domain => "local.";
        public int Port => registration.Port;

        public ValueTask DisposeAsync()
        {
            this.Disposed.TrySetResult();
            return default;
        }
    }
}
