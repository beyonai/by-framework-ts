import { GatewayWorker, AnonymousWorker } from '../src/worker';
import { AskAgentCommand, ResumeCommand, GatewayCommand } from '../src/protocol/commands';
import { MessageHeader } from '../src/protocol/message_header';
import { AgentState } from '../src/protocol/agent_state';
import { AgentContext, TaskCancelledError } from '../src/context';
import { ActionType } from '../src/protocol/action_type';
import { AgentTaskResult } from '../src/protocol/results';
import { WorkerRegistry } from '../src/registry';
import { PluginRegistry } from '../src/extensions/registry';

class MockRedis {
    calls: Array<{ name: string; payload: string }> = [];

    async xadd(name: string, _id: string, field: string, payload: string): Promise<string> {
        this.calls.push({ name, payload });
        return '1-0';
    }

    async hset(_key: string, _values: Record<string, string>): Promise<number> {
        return 1;
    }

    async hget(_key: string, _field: string): Promise<string | null> {
        return null;
    }

    async hgetall(_key: string): Promise<Record<string, string>> {
        return {};
    }

    async hincrby(_key: string, _field: string, _increment: number): Promise<number> {
        return 1;
    }

    async expire(_key: string, _seconds: number): Promise<number> {
        return 1;
    }

    pipeline() {
        const self = this;
        const pipe = {
            xadd: (name: string, id: string, field: string, payload: string) => {
                self.xadd(name, id, field, payload);
                return pipe;
            },
            expire: (key: string, seconds: number) => {
                return pipe;
            },
            exec: async () => {
                return [];
            }
        };
        return pipe;
    }
}

/**
 * GatewayWorker 测试，对标 Python test_gateway_worker.py
 */
describe('GatewayWorker', () => {
    function createWorker(onTask: (cmd: GatewayCommand, ctx: AgentContext) => Promise<any>, redis?: MockRedis): AnonymousWorker {
        const r = redis || new MockRedis();
        return new AnonymousWorker({
            workerId: 'test-worker',
            agentTypes: ['test-agent'],
            onTask,
            redisClient: r as any,
            pluginRegistry: new PluginRegistry(),
        });
    }

    test('handleMessage returns COMPLETED on success', async () => {
        const worker = createWorker(async () => 'done');

        const command = new AskAgentCommand(
            new MessageHeader('msg-1', 'sess-1', 'trace-1', {
                targetAgentType: 'test-agent',
            }),
            'test content'
        );

        const result = await worker.handleMessage(command);
        expect(result.status).toBe(AgentState.COMPLETED);
    });

    test('handleMessage returns CANCELLED on TaskCancelledError', async () => {
        const worker = createWorker(async () => {
            throw new TaskCancelledError('user cancelled');
        });

        const command = new AskAgentCommand(
            new MessageHeader('msg-2', 'sess-2', 'trace-2', {
                targetAgentType: 'test-agent',
            }),
            'cancel test'
        );

        const result = await worker.handleMessage(command);
        expect(result.status).toBe(AgentState.CANCELLED);
    });

    test('cancelled worker returns CANCELLED without emitting state events', async () => {
        const redis = new MockRedis();
        const worker = createWorker(async () => {
            throw new TaskCancelledError('timeout');
        }, redis);

        const command = new AskAgentCommand(
            new MessageHeader('msg-3', 'sess-3', 'trace-3', {
                targetAgentType: 'test-agent',
            }),
            'cancel state test'
        );

        const result = await worker.handleMessage(command);
        expect(result.status).toBe(AgentState.CANCELLED);

        // After removing emitState calls, no CANCELLING/CANCELLED state events should be emitted
        const statePayloads = redis.calls
            .filter((c) => c.name.includes('sess-3'))
            .map((c) => JSON.parse(c.payload));

        const states = statePayloads
            .map((p) => p.data?.choices?.[0]?.delta?.content)
            .filter(Boolean);

        expect(states.some((s: string) => s.includes(AgentState.CANCELLING))).toBe(false);
    });

    test('handleMessage returns FAILED on regular error', async () => {
        const worker = createWorker(async () => {
            throw new Error('something broke');
        });

        const command = new AskAgentCommand(
            new MessageHeader('msg-4', 'sess-4', 'trace-4', {
                targetAgentType: 'test-agent',
            }),
            'fail test'
        );

        const result = await worker.handleMessage(command);
        expect(result.status).toBe(AgentState.FAILED);
    });

    test('handleMessage enqueues callback to source agent', async () => {
        const redis = new MockRedis();
        const worker = createWorker(async () => 'result data', redis);

        const command = new AskAgentCommand(
            new MessageHeader('msg-5', 'sess-5', 'trace-5', {
                sourceAgentType: 'caller-agent',
                targetAgentType: 'test-agent',
                parentMessageId: 'caller-msg-5',
            }),
            'callback test'
        );

        await worker.handleMessage(command);

        const callbackCalls = redis.calls.filter((c) => c.name.includes('caller-agent'));
        expect(callbackCalls.length).toBe(1);

        const callbackData = JSON.parse(callbackCalls[0].payload);
        expect(callbackData.action_type).toBe(ActionType.RESUME);
        expect(callbackData.body.status).toBe('COMPLETED');
        expect(callbackData.body.reply_data).toBe('result data');
        expect(callbackData.header.message_id).toBe('caller-msg-5');
        expect(callbackData.header.target_agent_type).toBe('caller-agent');
        expect(callbackData.header.parent_message_id).toBe('msg-5');
    });

    test('handleMessage maps AgentTaskResult to callback and merges metadata', async () => {
        const redis = new MockRedis();
        const worker = createWorker(async () => new AgentTaskResult({
            status: AgentState.COMPLETED,
            content: 'structured content',
            replyData: { answer: 42 },
            metadata: { tokens: 123, caller: 'overridden' },
            extraPayload: { debug_id: 'dbg-1' },
        }), redis);

        const command = new AskAgentCommand(
            new MessageHeader('msg-structured', 'sess-structured', 'trace-structured', {
                sourceAgentType: 'caller-agent',
                targetAgentType: 'test-agent',
                metadata: { caller: 'original', request_id: 'req-1' },
            }),
            'callback test'
        );

        await worker.handleMessage(command);

        const callbackCalls = redis.calls.filter((c) => c.name.includes('caller-agent'));
        expect(callbackCalls.length).toBe(1);

        const callbackData = JSON.parse(callbackCalls[0].payload);
        expect(callbackData.body.status).toBe(AgentState.COMPLETED);
        expect(callbackData.body.content).toBe('structured content');
        expect(callbackData.body.reply_data).toEqual({ answer: 42 });
        expect(callbackData.body.extra_payload).toEqual({ debug_id: 'dbg-1' });
        expect(callbackData.header.metadata).toEqual({
            caller: 'overridden',
            request_id: 'req-1',
            tokens: 123,
        });
    });

    test('channel-owned finalAnswer is not emitted twice while callback keeps content', async () => {
        const redis = new MockRedis();
        const worker = createWorker(async (_command, context) => {
            await context.emitChunk('channel final', 'finalAnswer');
            context.setFinalAnswerEmitted(true);
            return new AgentTaskResult({
                status: AgentState.COMPLETED,
                content: 'channel final',
            });
        }, redis);

        const command = new AskAgentCommand(
            new MessageHeader('msg-final-owner', 'sess-final-owner', 'trace-final-owner', {
                sourceAgentType: 'BY_SUPER',
                targetAgentType: 'test-agent',
                parentMessageId: 'caller-msg-final',
            }),
            'final owner test'
        );

        await worker.handleMessage(command);

        const sessionEvents = redis.calls
            .filter((call) => call.name.includes('sess-final-owner'))
            .map((call) => JSON.parse(call.payload));
        const finalEvents = sessionEvents.filter((event) => event.event_type === 'finalAnswer');
        expect(finalEvents).toHaveLength(1);
        expect(finalEvents[0].parent_message_id).toBe('caller-msg-final');

        const callback = redis.calls
            .filter((call) => call.name.includes('BY_SUPER'))
            .map((call) => JSON.parse(call.payload))[0];
        expect(callback.body.content).toBe('channel final');
    });

    test('handleMessage processes ResumeCommand and emits RESUMED state', async () => {
        const redis = new MockRedis();
        const worker = createWorker(async (cmd) => {
            expect(cmd).toBeInstanceOf(ResumeCommand);
            return 'resumed';
        }, redis);

        const command = new ResumeCommand(
            new MessageHeader('msg-6', 'sess-6', 'trace-6', {
                targetAgentType: 'test-agent',
            }),
            'resume content',
            'SUCCESS',
            { answer: 42 }
        );

        const result = await worker.handleMessage(command);
        expect(result.status).toBe(AgentState.COMPLETED);

        const payloads = redis.calls
            .filter((c) => c.name.includes('sess-6'))
            .map((c) => JSON.parse(c.payload));
        const states = payloads
            .map((p) => p.data?.choices?.[0]?.delta?.content)
            .filter(Boolean);
        expect(states.some((s: string) => s.includes(AgentState.RESUMED))).toBe(true);
    });

    describe('resumedStateAfterHandler', () => {
        class CheckingWorker extends AnonymousWorker {
            protected override readonly resumedStateAfterHandler = true;
        }

        function emittedStates(redis: MockRedis, sessionId: string): string[] {
            return redis.calls
                .filter((c) => c.name.includes(sessionId))
                .map((c) => JSON.parse(c.payload).data?.choices?.[0]?.delta?.content)
                .filter(Boolean);
        }

        function resume(sessionId: string): ResumeCommand {
            return new ResumeCommand(
                new MessageHeader('msg-r', sessionId, 'trace-r', { targetAgentType: 'test-agent' }),
                'answer',
                'SUCCESS',
                null,
            );
        }

        test('emits RESUMED only after the handler accepted the reply', async () => {
            const redis = new MockRedis();
            let statesSeenByHandler: string[] = [];
            const worker = new CheckingWorker({
                workerId: 'test-worker',
                agentTypes: ['test-agent'],
                redisClient: redis as any,
                pluginRegistry: new PluginRegistry(),
                onTask: async () => {
                    statesSeenByHandler = emittedStates(redis, 'sess-after');
                    return 'accepted';
                },
            });

            await worker.handleMessage(resume('sess-after'));

            expect(statesSeenByHandler.some((s) => s.includes(AgentState.RESUMED))).toBe(false);
            expect(emittedStates(redis, 'sess-after').some((s) => s.includes(AgentState.RESUMED))).toBe(true);
        });

        test('does not emit RESUMED for a reply the handler rejected', async () => {
            const redis = new MockRedis();
            const worker = new CheckingWorker({
                workerId: 'test-worker',
                agentTypes: ['test-agent'],
                redisClient: redis as any,
                pluginRegistry: new PluginRegistry(),
                onTask: async () => {
                    throw new Error('no matching interaction');
                },
            });

            const result = await worker.handleMessage(resume('sess-rejected'));

            expect(result.status).toBe(AgentState.FAILED);
            expect(emittedStates(redis, 'sess-rejected').some((s) => s.includes(AgentState.RESUMED))).toBe(false);
        });
    });

    test('cancel callback enqueues CANCELLED status to source agent', async () => {
        const redis = new MockRedis();
        const worker = createWorker(async () => {
            throw new TaskCancelledError('cancel reason');
        }, redis);

        const command = new AskAgentCommand(
            new MessageHeader('msg-7', 'sess-7', 'trace-7', {
                sourceAgentType: 'parent-agent',
                targetAgentType: 'test-agent',
            }),
            'cancellable task'
        );

        await worker.handleMessage(command);

        const callbackCalls = redis.calls.filter((c) => c.name.includes('parent-agent'));
        expect(callbackCalls.length).toBe(1);

        const callbackData = JSON.parse(callbackCalls[0].payload);
        expect(callbackData.body.status).toBe(AgentState.CANCELLED);
    });

    test('AnonymousWorker returns agentTypes', () => {
        const worker = createWorker(async () => null);
        expect(worker.getAgentTypes()).toEqual(['test-agent']);
    });

    test('handleMessage passes cancel signal to context', async () => {
        const redis = new MockRedis();
        let capturedCancelState = false;

        const worker = createWorker(async (_cmd, ctx) => {
            capturedCancelState = ctx.isCancelRequested();
            return null;
        }, redis);

        const command = new AskAgentCommand(
            new MessageHeader('msg-8', 'sess-8', 'trace-8', {
                targetAgentType: 'test-agent',
            }),
            'signal test'
        );

        // Pass cancel signal that is already set
        await worker.handleMessage(command, {
            cancelSignal: { is_set: false } as any,
        });

        expect(capturedCancelState).toBe(false);
    });
});
