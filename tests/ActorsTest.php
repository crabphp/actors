<?php

declare(strict_types=1);

namespace Crab\Actors\Tests;

use Crab\Actors\Actors;
use Crab\Contracts\Actors\Inbox;
use Crab\Contracts\Actors\NoReply;
use Crab\Contracts\Broadcast\Carrier;
use Crab\Engine\Async\Async;
use Crab\Engine\Async\Cancellation;
use Crab\Engine\Async\CancelledException;
use Crab\Engine\Async\Task;
use Crab\Engine\EventLoop;
use PHPUnit\Framework\TestCase;

final class ActorsTest extends TestCase
{
    public function testListedOnTheLocalCarrierTheActorsServerRunsNothingAndStartGoesOn(): void
    {
        // With the local carrier an actor runs in the process that sends to it: the server has nothing to do.
        $app = \Crab\App::configure()
            ->withPlugins([\Crab\Broadcast\BroadcastPlugin::class, \Crab\Actors\ActorsPlugin::class])
            ->create();
        self::assertSame(['actors'], $app->with());
        self::assertSame([], $app->alongside(['actors']));
        self::assertInstanceOf(\Crab\Engine\Runtime::class, $app->runtime('tcp://127.0.0.1:0'));
    }

    public function testAnAskKeepsToItsTimeoutAndCancellationWhileTheReplyChannelIsMade(): void
    {
        $loop = EventLoop::current();
        $carrier = new SlowSubscribingCarrier();
        $actors = new Actors(carrier: $carrier);
        $ask = static fn(
            float $timeout,
            ?Cancellation $cancellation = null,
        ): Task => Task::spawn($loop, static function () use ($actors, $timeout, $cancellation): string {
            try {
                $actors->ask(Counter::class, 'k', 'add', timeout: $timeout, cancellation: $cancellation);
                return 'answered';
            } catch (NoReply $error) {
                return 'timed out';
            } catch (CancelledException) {
                return 'cancelled';
            }
        });
        $timed = $ask(0.02);
        $stopped = new Cancellation();
        $cancelled = $ask(30.0, $stopped);
        $patient = $ask(30.0);
        while ($carrier->finish === null) {
            Async::sleep($loop, 0.0);
        }
        // The subscription is still being made: the short ask gives up at its time, the cancelled one at once.
        self::assertSame('timed out', $timed->await());
        $stopped->cancel();
        self::assertSame('cancelled', $cancelled->await());
        self::assertFalse($patient->isComplete(), 'One caller giving up gave up the shared subscription.');
        $patient->cancel();
        ($carrier->finish)();
        $actors->stop();
    }

    public function testStoppingWhileTheReplyChannelIsMadeRefusesTheAsk(): void
    {
        $loop = EventLoop::current();
        $carrier = new SlowSubscribingCarrier();
        $actors = new Actors(carrier: $carrier);
        $asked = Task::spawn($loop, static function () use ($actors): string {
            try {
                $actors->ask(Counter::class, 'k', 'add', timeout: 10.0);
                return 'answered';
            } catch (NoReply $error) {
                return $error->getMessage();
            }
        });
        try {
            $this->waitUntil('reply channel subscription', static fn(): bool => $carrier->finish !== null);
            $actors->stop();
            self::assertStringContainsString('stopping', $asked->await());
        } finally {
            $carrier->finish?->__invoke();
            $actors->stop();
        }
        $this->waitUntil('late reply subscription completion', static fn(): bool => $carrier->finished);
        self::assertSame([], $carrier->channels, 'Stopping leaked a subscription that completed later.');
    }

    public function testStoppingLeavesItsReplyChannelAndKeepsOtherCarrierSubscribers(): void
    {
        $carrier = new SharedCarrier();
        $carrier->subscribe('broadcast', static function (): void {}, static function (): void {});
        $actors = new Actors(carrier: $carrier);
        try {
            $actors->ask(Counter::class, 'remote', 'ignored', timeout: 0.01);
        } catch (NoReply) {
        } finally {
            $actors->stop();
        }

        self::assertSame(['broadcast'], $carrier->channels());
    }

    public function testStoppingWithdrawsATellWaitingBehindAPublication(): void
    {
        $carrier = new SlowPublishingCarrier();
        $actors = new Actors(carrier: $carrier);
        $loop = EventLoop::current();
        $first = Task::spawn($loop, static fn() => $actors->tell(Counter::class, 'remote', 'first'));
        $this->waitUntil('first publication', static fn(): bool => $carrier->held !== []);
        $second = Task::spawn($loop, static function () use ($actors): string {
            try {
                $actors->tell(Counter::class, 'remote', 'second');
                return 'published';
            } catch (NoReply $error) {
                return $error->getMessage();
            }
        });
        try {
            Async::sleep($loop, 0.0);
            $actors->stop();
            Async::sleep($loop, 0.0);
            self::assertTrue($second->isComplete(), 'A queued tell kept waiting after shutdown.');
            self::assertStringContainsString('stopping', $second->result());
        } finally {
            $carrier->held[0]();
            $actors->stop();
            Async::sleep($loop, 0.0);
            // A broken implementation may have started the second publication.
            foreach (array_slice($carrier->held, 1) as $finish) {
                $finish();
            }
            $first->await();
            $second->await();
        }
        self::assertCount(1, $carrier->sent, 'A queued message was published after shutdown.');
    }

    public function testAnAskKeepsToItsTimeoutAndCancellationWhileItsMessageIsPublished(): void
    {
        $loop = EventLoop::current();
        $carrier = new SlowPublishingCarrier();
        $actors = new Actors(carrier: $carrier);
        $ask = static fn(
            float $timeout,
            ?Cancellation $cancellation = null,
        ): Task => Task::spawn($loop, static function () use ($actors, $timeout, $cancellation): string {
            try {
                $actors->ask(Counter::class, 'k', 'add', timeout: $timeout, cancellation: $cancellation);
                return 'answered';
            } catch (NoReply) {
                return 'timed out';
            } catch (CancelledException) {
                return 'cancelled';
            }
        });
        $timed = $ask(0.02);
        while ($carrier->held === []) {
            Async::sleep($loop, 0.0);
        }
        // Its message is still being published: the ask gives up at its time all the same.
        self::assertSame('timed out', $timed->await());
        // The next ask is in line behind that publish, and its cancellation ends it there.
        $stopped = new Cancellation();
        $cancelled = $ask(30.0, $stopped);
        Async::sleep($loop, 0.0);
        $stopped->cancel();
        self::assertSame('cancelled', $cancelled->await());
        $carrier->held[0]();
        Async::sleep($loop, 0.0);
        self::assertCount(1, $carrier->sent, 'An ask cancelled before its turn was sent all the same.');
        $actors->stop();
    }

    public function testARemoteAskAndALaterTellArePublishedInTheOrderSent(): void
    {
        $loop = EventLoop::current();
        $carrier = new SlowPublishingCarrier(hold: false);
        $actors = new Actors(carrier: $carrier);
        $asked = Task::spawn($loop, static function () use ($actors): void {
            try {
                $actors->ask(Counter::class, 'k', 'first', timeout: 0.05);
            } catch (NoReply) {
            }
        });
        Async::sleep($loop, 0.0);
        $actors->tell(Counter::class, 'k', 'second');
        $asked->await();
        self::assertSame(
            ['first', 'second'],
            array_map(static fn(string $sent): mixed => json_decode($sent, true)['d'], $carrier->sent),
        );
        $actors->stop();
    }

    public function testAnAskCancelledAsItsReplyChannelIsReadyLeavesTheLineForTheMessagesAfterIt(): void
    {
        $loop = EventLoop::current();
        $stopped = new Cancellation();
        $carrier = new SlowPublishingCarrier(hold: false);
        // Cancelled by a task woken as the reply channel is made: it runs before the ask goes on to wait.
        $wake = null;
        Task::spawn($loop, static function () use ($loop, $stopped, &$wake): void {
            Async::await($loop, static function (\Closure $resume) use (&$wake): null {
                $wake = $resume;
                return null;
            });
            $stopped->cancel();
        });
        $carrier->subscribed = static function () use (&$wake): void {
            $wake();
        };
        $actors = new Actors(carrier: $carrier);
        $asked = Task::spawn($loop, static function () use ($actors, $stopped): string {
            try {
                $actors->ask(Counter::class, 'k', 'first', cancellation: $stopped);
                return 'answered';
            } catch (CancelledException) {
                return 'cancelled';
            }
        });
        self::assertSame('cancelled', $asked->await());
        $actors->tell(Counter::class, 'k', 'second');
        self::assertSame(
            ['second'],
            array_map(static fn(string $sent): mixed => json_decode($sent, true)['d'], $carrier->sent),
        );
        $actors->stop();
    }

    public function testEachKeyHasOneActorThatKeepsItsStateBetweenMessages(): void
    {
        $actors = new Actors();

        self::assertSame(1, $actors->ask(Counter::class, 'a', 'add'));
        self::assertSame(2, $actors->ask(Counter::class, 'a', 'add'));
        self::assertSame(1, $actors->ask(Counter::class, 'b', 'add'));
        self::assertSame(2, $actors->count());

        $actors->stop();
    }

    public function testMessagesAreTakenOneAtATimeInTheOrderSent(): void
    {
        $actors = new Actors();
        Recorder::$seen = [];

        $actors->tell(Recorder::class, 'k', 1);
        $actors->tell(Recorder::class, 'k', 2);
        $actors->tell(Recorder::class, 'k', 3);
        $seen = $actors->ask(Recorder::class, 'k', 'seen');

        self::assertSame(['start 1', 'end 1', 'start 2', 'end 2', 'start 3', 'end 3'], $seen);
        $actors->stop();
    }

    public function testMessagesAndRepliesTravelAsJson(): void
    {
        $actors = new Actors();

        $reply = $actors->ask(Echoes::class, 'k', [
            'at' => new \DateTimeImmutable('2026-01-31 12:00:00 UTC'),
            'n' => 1.0,
        ]);

        self::assertSame(
            ['at' => ['date' => '2026-01-31 12:00:00.000000', 'timezone_type' => 3, 'timezone' => 'UTC'], 'n' => 1.0],
            $reply,
        );
        $this->expectException(\InvalidArgumentException::class);
        $actors->tell(Echoes::class, 'k', ['bytes' => "\xff"]);
    }

    public function testAnActorMustRequireAnInboxAndStringKey(): void
    {
        $actors = new Actors();
        foreach ([MissingKey::class, WrongKey::class, PrivateHandle::class] as $actor) {
            $failure = null;
            try {
                $actors->ask($actor, 'k', null);
            } catch (\InvalidArgumentException $error) {
                $failure = $error;
            }
            self::assertInstanceOf(\InvalidArgumentException::class, $failure, "{$actor} was accepted.");
            self::assertStringContainsString('must', $failure->getMessage());
        }
        $actors->stop();
    }

    public function testAnAskRejectsAnInvalidTimeoutBeforeSending(): void
    {
        $actors = new Actors();
        foreach ([-1.0, INF, NAN] as $timeout) {
            $failure = null;
            try {
                $actors->ask(Counter::class, 'k', null, timeout: $timeout);
            } catch (\InvalidArgumentException $error) {
                $failure = $error;
            }
            self::assertInstanceOf(\InvalidArgumentException::class, $failure);
        }
        self::assertSame(0, $actors->count());
        $actors->stop();
    }

    public function testStoppingRefusesPendingRemoteAsksAndLogsLaterMessages(): void
    {
        $failed = new \ArrayObject();
        $carrier = new SlowPublishingCarrier(hold: false);
        $actors = new Actors(carrier: $carrier, logger: new class($failed) extends \Psr\Log\AbstractLogger {
            public function __construct(
                private \ArrayObject $failed,
            ) {}

            public function log($level, string|\Stringable $message, array $context = []): void
            {
                $this->failed[] = "{$level}: {$message}";
            }
        });
        $loop = EventLoop::current();
        $asked = Task::spawn($loop, static function () use ($actors): string {
            try {
                $actors->ask(Counter::class, 'remote', 'add', timeout: 1.0);
                return 'answered';
            } catch (NoReply $error) {
                return $error->getMessage();
            }
        });
        $this->waitUntil('remote ask publication', static fn(): bool => $carrier->sent !== []);

        $actors->stop();
        self::assertStringContainsString('stopping', $asked->await());
        $actors->tell(Counter::class, 'remote', 'later');
        self::assertCount(1, $carrier->sent);
        self::assertStringContainsString('stopping', $failed[0]);
    }

    public function testAnIdleActorEndsAndItsNextMessageStartsItAfresh(): void
    {
        $actors = new Actors(idle: 0.05);

        self::assertSame(1, $actors->ask(Counter::class, 'a', 'add'));
        self::assertSame(2, $actors->ask(Counter::class, 'a', 'add'));
        Async::sleep(EventLoop::current(), 0.1);

        self::assertSame(0, $actors->count());
        self::assertSame(1, $actors->ask(Counter::class, 'a', 'add'));
        $actors->stop();
    }

    public function testAnActorThatFailsRefusesTheAskAndIsStartedAgainByTheNextMessage(): void
    {
        $failed = new \ArrayObject();
        $actors = new Actors(logger: new class($failed) extends \Psr\Log\AbstractLogger {
            public function __construct(
                private \ArrayObject $failed,
            ) {}

            public function log($level, string|\Stringable $message, array $context = []): void
            {
                $this->failed[] = "{$level}: {$message}";
            }
        });

        self::assertSame(1, $actors->ask(Counter::class, 'a', 'add'));
        try {
            $actors->ask(Counter::class, 'a', 'fail');
            self::fail('The ask was answered.');
        } catch (NoReply $error) {
            self::assertStringContainsString('did not reply: it failed: told to', $error->getMessage());
        }
        self::assertSame(1, $actors->ask(Counter::class, 'a', 'add'));
        self::assertSame(['error: ' . Counter::class . ' for "a" failed: told to'], $failed->getArrayCopy());
        $actors->stop();
    }

    public function testMessagesAnActorLeftAreGivenToItsNextRun(): void
    {
        $actors = new Actors();

        $actors->tell(Counter::class, 'a', 'add');
        $actors->tell(Counter::class, 'a', 'quit');
        $actors->tell(Counter::class, 'a', 'add');

        self::assertSame(2, $actors->ask(Counter::class, 'a', 'add'));
        $actors->stop();
    }

    public function testAnAskEndsAtItsTimeoutOrItsCancellation(): void
    {
        $actors = new Actors();

        try {
            $actors->ask(Counter::class, 'a', 'ignore', timeout: 0.05);
            self::fail('The ask was answered.');
        } catch (NoReply $error) {
            self::assertStringContainsString('did not reply within 0.05 seconds', $error->getMessage());
        }

        $cancellation = new Cancellation();
        EventLoop::current()->delay(0.02, static fn() => $cancellation->cancel());
        $this->expectException(CancelledException::class);
        try {
            $actors->ask(Counter::class, 'a', 'ignore', cancellation: $cancellation);
        } finally {
            $actors->stop();
        }
    }

    public function testAnAskOfAnotherProcessNamesTheTimeoutItWasGiven(): void
    {
        $actors = new Actors(carrier: new SlowPublishingCarrier(hold: false));

        $this->expectException(NoReply::class);
        $this->expectExceptionMessage('did not reply within 0.05 seconds.');
        try {
            $actors->ask(Counter::class, 'a', 'add', timeout: 0.05);
        } finally {
            $actors->stop();
        }
    }

    public function testAMessageTheActorReturnsWithoutReplyingToIsRefused(): void
    {
        $actors = new Actors();

        $this->expectException(NoReply::class);
        $this->expectExceptionMessage('it returned without replying.');
        $actors->ask(Counter::class, 'a', 'quit');
    }

    public function testStoppingEndsTheActorsAndCancelsWhatTheyWaitOn(): void
    {
        $actors = new Actors(logger: new class extends \Psr\Log\AbstractLogger {
            public function log($level, string|\Stringable $message, array $context = []): void {}
        });
        $loop = EventLoop::current();
        $asked = Task::spawn($loop, static fn() => $actors->ask(Counter::class, 'a', 'wait'));
        Async::sleep($loop, 0.01);

        $actors->stop();

        try {
            $asked->await();
            self::fail('The ask was answered.');
        } catch (NoReply $error) {
            self::assertStringContainsString('the process it runs in is stopping.', $error->getMessage());
        }
        self::assertSame(0, $actors->count());
        $this->expectException(NoReply::class);
        $this->expectExceptionMessage('stopping');
        $actors->ask(Counter::class, 'b', 'add');
    }

    public function testOnlyAClassWithHandleInboxAndKeyIsAnActor(): void
    {
        $actors = new Actors();
        foreach ([\stdClass::class, 'NoSuchActor', NotAnActor::class] as $class) {
            try {
                $actors->tell($class, 'k', null);
                self::fail("{$class} was taken for an actor.");
            } catch (\InvalidArgumentException) {
            }
        }
        $this->expectException(\InvalidArgumentException::class);
        $actors->tell(Counter::class, '', null);
    }

    public function testWithACarrierEachKeyRunsInTheServerProcessItBelongsTo(): void
    {
        $carrier = new SharedCarrier();
        $loop = EventLoop::current();
        $web = new Actors(carrier: $carrier, workers: 2);
        $first = new Actors(carrier: $carrier, workers: 2);
        $second = new Actors(carrier: $carrier, workers: 2);
        $stop = new Cancellation();
        $servers = [
            Task::spawn($loop, static fn() => $first->serve([0], $stop)),
            Task::spawn($loop, static fn() => $second->serve([1], $stop)),
        ];
        Async::sleep($loop, 0.01);

        foreach (range(1, 8) as $i) {
            $web->tell(Counter::class, "key-{$i}", 'add');
        }
        foreach (range(1, 8) as $i) {
            self::assertSame(2, $web->ask(Counter::class, "key-{$i}", 'add'));
        }
        self::assertSame(0, $web->count());
        self::assertSame(8, $first->count() + $second->count());
        self::assertGreaterThan(0, $first->count());
        self::assertGreaterThan(0, $second->count());

        // An actor asks another, wherever it runs.
        Forwarder::$actors = $first;
        self::assertSame(3, $web->ask(Forwarder::class, 'f', 'key-1'));
        self::assertSame(4, $web->ask(Forwarder::class, 'g', 'key-1'));

        $stop->cancel();
        foreach ($servers as $server) {
            $server->await();
        }
        self::assertSame(0, $first->count() + $second->count());
        $this->expectException(NoReply::class);
        $web->ask(Counter::class, 'key-1', 'add', timeout: 0.05);
    }

    public function testTheServerNeedsACarrier(): void
    {
        $this->expectException(\LogicException::class);
        $this->expectExceptionMessage('broadcast.carrier to redis');
        new Actors()->serve([0], new Cancellation());
    }

    private function waitUntil(string $what, \Closure $ready): void
    {
        $deadline = (hrtime(true) / 1e9) + 2.0;
        while (!$ready()) {
            self::assertLessThan($deadline, hrtime(true) / 1e9, "Waiting for {$what}.");
            Async::sleep(EventLoop::current(), 0.001);
        }
    }
}

final class Counter
{
    public function handle(Inbox $inbox, string $key): void
    {
        $count = 0;
        foreach ($inbox as $message) {
            match ($message->data) {
                'add' => $message->reply(++$count),
                'fail' => throw new \RuntimeException('told to'),
                'quit', 'ignore' => null,
                'wait' => Async::sleep(EventLoop::current(), 10, $inbox->cancellation()),
            };
            if ($message->data === 'quit') {
                return;
            }
        }
    }
}

final class Recorder
{
    /** @var list<string> */
    public static array $seen = [];

    public function handle(Inbox $inbox, string $key): void
    {
        foreach ($inbox as $message) {
            if ($message->data === 'seen') {
                $message->reply(self::$seen);
                continue;
            }
            self::$seen[] = "start {$message->data}";
            Async::sleep(EventLoop::current(), 0.005);
            self::$seen[] = "end {$message->data}";
        }
    }
}

final class Echoes
{
    public function handle(Inbox $inbox, string $key): void
    {
        foreach ($inbox as $message) {
            $message->reply($message->data);
        }
    }
}

final class MissingKey
{
    public function handle(Inbox $inbox): void {}
}

final class WrongKey
{
    public function handle(Inbox $inbox, int $key): void {}
}

final class PrivateHandle
{
    private function handle(Inbox $inbox, string $key): void {}
}

final class Forwarder
{
    public static Actors $actors;

    public function handle(Inbox $inbox, string $key): void
    {
        foreach ($inbox as $message) {
            $message->reply(self::$actors->ask(Counter::class, $message->data, 'add'));
        }
    }
}

final class NotAnActor
{
    public function handle(string $key): void {}
}

/**
 * A carrier whose subscription is held until the test lets it finish, as a slow connection holds it.
 */
final class SlowSubscribingCarrier implements Carrier
{
    public ?\Closure $finish = null;
    public bool $finished = false;
    /**
     * @var array<string, true>
     */
    public array $channels = [];

    public function publish(array $channels, string $message): void {}

    public function subscribe(string $channel, \Closure $receive, \Closure $gap): void
    {
        Async::await(EventLoop::current(), function (\Closure $resume): null {
            $this->finish = $resume;
            return null;
        });
        $this->channels[$channel] = true;
        $this->finished = true;
    }

    public function unsubscribe(string $channel): void
    {
        unset($this->channels[$channel]);
    }

    public function close(): void {}
}

final class SlowPublishingCarrier implements Carrier
{
    /** @var list<\Closure> */
    public array $held = [];
    /** @var list<string> */
    public array $sent = [];

    public function __construct(
        private readonly bool $hold = true,
    ) {}

    public function publish(array $channels, string $message): void
    {
        $this->sent[] = $message;
        if (!$this->hold) {
            return;
        }
        Async::await(EventLoop::current(), function (\Closure $resume): null {
            $this->held[] = $resume;
            return null;
        });
    }

    public ?\Closure $subscribed = null;

    public function subscribe(string $channel, \Closure $receive, \Closure $gap): void
    {
        $this->subscribed?->__invoke();
    }

    public function unsubscribe(string $channel): void {}

    public function close(): void {}
}

/**
 * Carries between the Actors of one test as Redis would between processes: later, and to every subscriber.
 */
final class SharedCarrier implements Carrier
{
    /** @var array<string, \Closure(string, string): void> */
    private array $receivers = [];

    /**
     * @return list<string>
     */
    public function channels(): array
    {
        return array_keys($this->receivers);
    }

    public function publish(array $channels, string $message): void
    {
        foreach ($channels as $channel) {
            EventLoop::current()->defer(function () use ($channel, $message): void {
                ($this->receivers[$channel] ?? null)?->__invoke($channel, $message);
            });
        }
    }

    public function subscribe(string $channel, \Closure $receive, \Closure $gap): void
    {
        $this->receivers[$channel] = $receive;
    }

    public function unsubscribe(string $channel): void
    {
        unset($this->receivers[$channel]);
    }

    public function close(): void
    {
        $this->receivers = [];
    }
}
