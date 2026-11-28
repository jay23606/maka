/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import { batch, cleanup, Scroll, signal, Text, View } from 'nsh';
import { Input } from 'nsh/base';
import type {
  AgentBackendPreference,
  AgentDeliveryPage,
  AgentHistoryPage,
  AgentInteractionSummary,
  AgentSession,
} from '../../../../packages/plugin-sdk/src/index.js';
import { rootClient, type RootSubscription } from './rootClient';
import type { Output } from './host';
import type { RootWrites } from './rootWrites';
import { checkoutPath, type RootInfo, type ScopedSessionRef } from './scopedRoots';
import { InteractionAction, InteractionComposer } from './InteractionComposer';
import { RemoteFiles } from './RemoteFiles';
import { tr } from './locale';
import { createText, errorText, renderText, UiError } from './text';
import {
  bodyTextStyle,
  C,
  captionTextStyle,
  Header,
  inputTextStyle,
  type BrowserHeader,
} from './ui';

type History = Extract<AgentHistoryPage, { kind: 'ready' }>;

export function RemoteConversation(props: {
  session: ScopedSessionRef;
  root: RootInfo;
  browser: BrowserHeader;
  local(): void;
  blocked(): boolean;
  draft(): string;
  edit(text: string): void;
  completeSend(message: string, result: Output<'agent', 'send'>): void;
  sending(): boolean;
  setSending(value: boolean): void;
  setTitle(title: string): void;
  checkConnection(): void;
  sends: RootWrites<'send'>;
  approvals: RootWrites<'respond'>;
  writesChanged(): number;
}) {
  const { rootId, sessionId } = props.session;
  const host = rootClient(rootId);
  const session = signal<AgentSession | null>(null);
  const history = signal<History | null>(null);
  const older = signal<History[]>([]);
  const pending = signal<AgentInteractionSummary[]>([]);
  const failure = createText();
  const actionError = createText();
  const loading = signal(true);
  const paging = signal(false);
  const files = signal(false);
  let alive = true;
  let stream: RootSubscription<AgentDeliveryPage> | undefined;
  let generation = 0;

  const streamClose = () => {
    const opened = stream;
    stream = undefined;
    if (opened)
      void opened
        .close()
        .catch((reason) => console.warn('Could not close conversation updates:', reason));
  };
  cleanup(() => {
    alive = false;
    streamClose();
  });

  const tail = async (current: () => boolean) => {
    const [observed, page, requests] = await Promise.all([
      host.query('agent', 'observe', { sessionId }),
      host.query('agent', 'history', { sessionId, position: { kind: 'tail' }, view: 'chat' }),
      host.query('agent', 'pendingInteractions', { sessionId }),
    ]);
    if (!current()) return null;
    if (observed.session.id !== sessionId || page.kind !== 'ready')
      throw new UiError('Could not open the conversation.');
    batch(() => {
      session.set(observed.session);
      props.setTitle(observed.session.title);
      history.set(page);
      pending.set(requests.entries);
      loading.set(false);
    });
    return page;
  };

  const refresh = async () => {
    const reading = ++generation;
    const current = () => alive && reading === generation;
    streamClose();
    failure.set('');
    try {
      const page = await tail(current);
      if (!page) return;
      const opened = await host.subscribe('watch', { sessionId, after: page.through ?? 0 });
      if (!current()) {
        await opened.close();
        return;
      }
      stream = opened;
      while (current()) {
        const item = await opened.next();
        if (!current()) return;
        if (item === null) throw new UiError('Conversation updates ended. Refresh to reconnect.');
        if (item.kind === 'interactions') pending.set(item.pending.entries);
        if (item.kind === 'events' && item.events.length && item.nextAfter === item.through)
          await tail(current);
      }
    } catch (reason) {
      if (!current()) return;
      failure.set(errorText(reason, 'Could not open the conversation.'));
      loading.set(false);
      streamClose();
      props.checkConnection();
    }
  };
  void refresh();

  const before = () => (older()[0] ?? history())?.before;
  const loadOlder = async () => {
    const cursor = before();
    const through = history()?.through;
    if (!cursor || paging()) return;
    paging.set(true);
    try {
      const page = await host.query('agent', 'history', {
        sessionId,
        through,
        position: { kind: 'before', cursor },
        view: 'chat',
      });
      if (page.kind !== 'ready') throw new UiError('Could not open the conversation.');
      if (alive) older.set([page, ...older()]);
    } catch (reason) {
      if (alive) actionError.set(errorText(reason, 'Could not load conversation history.'));
    } finally {
      if (alive) paging.set(false);
    }
  };
  const chunks = () => [
    ...new Map(
      [...older(), ...(history() ? [history()!] : [])]
        .flatMap((page) => page.chunks)
        .map(
          (chunk) => [JSON.stringify([chunk.position, chunk.field, chunk.offset]), chunk] as const,
        ),
    ).values(),
  ];

  const backend = async (): Promise<AgentBackendPreference> => {
    const configured = session()?.backend;
    if (configured) return configured;
    if (props.root.endpoints.includes('settings')) {
      const page = await host.query('settings', 'models', { kind: 'start' });
      if (page.kind === 'ready' && page.defaultModel.kind === 'ready') {
        const { connectionId, modelId, serviceTier } = page.defaultModel.choice.selection;
        return { kind: 'model', connectionId, modelId, serviceTier };
      }
    }
    throw new UiError('Choose a default model on {computer}.', { computer: props.root.name });
  };
  const retainedSend = () => {
    props.writesChanged();
    return props.sends.get(rootId, sessionId);
  };
  const sending = () => {
    const retained = retainedSend();
    return props.sending() || (retained !== undefined && props.sends.running(retained));
  };
  const retryApprovals = () => {
    props.writesChanged();
    return props.approvals
      .all()
      .filter(
        (write) =>
          write.rootId === rootId &&
          write.input.sessionId === sessionId &&
          !props.approvals.running(write),
      );
  };
  const retryApproval = async (requestId: string) => {
    actionError.set('');
    try {
      const result = await props.approvals.retry(rootId, requestId);
      if (!alive) return;
      if (result.kind !== 'recorded') throw new UiError('Could not submit the answer.');
      void refresh();
    } catch (reason) {
      if (alive) actionError.set(errorText(reason, 'Could not submit the answer.'));
      props.checkConnection();
    }
  };
  const send = async () => {
    const original = retainedSend();
    const message = original?.input.message ?? props.draft().trim();
    if (!message || !session() || sending() || props.blocked() || failure()) return;
    props.setSending(true);
    actionError.set('');
    try {
      const result = await (async () => {
        if (original) return props.sends.retry(rootId, sessionId);
        const selected = await backend();
        if (!alive || props.blocked()) return;
        return props.sends.start(rootId, sessionId, {
          sessionId,
          message,
          backend: selected,
          attachments: [],
          expectedRunId: null,
          delivery: 'queue',
        });
      })();
      if (result) props.completeSend(message, result);
    } catch (reason) {
      if (alive) actionError.set(errorText(reason, 'Could not send the message.'));
      props.checkConnection();
    } finally {
      props.setSending(false);
    }
  };

  return (
    <View style={{ flex: 1, minHeight: 0, backgroundColor: C.background }}>
      <Header
        title={session()?.title ?? tr('Conversation')}
        subtitle={props.root.name}
        workspace={session() ? checkoutPath(session()!) : undefined}
        commands={props.browser.toggle}
        browser={props.browser}
        files={session() ? () => files.set(!files()) : undefined}
        actions={<InteractionAction label={tr('This computer')} onPress={props.local} />}
      />
      <If when={files()}>
        <RemoteFiles root={host} sessionId={sessionId} close={() => files.set(false)} />
      </If>
      <Scroll style={{ flex: 1, minHeight: 0 }}>
        <View style={{ gap: 12, padding: 16 }}>
          <If when={failure()}>
            <Text style={{ ...bodyTextStyle, color: C.danger }}>{renderText(failure())}</Text>
            <InteractionAction label={tr('Retry')} onPress={() => void refresh()} />
          </If>
          <If when={loading()}>
            <Text style={{ ...bodyTextStyle, color: C.secondary }}>{tr('Loading…')}</Text>
          </If>
          <If when={before()}>
            <InteractionAction
              label={tr('Load earlier messages')}
              disabled={paging()}
              onPress={() => void loadOlder()}
            />
          </If>
          <Each
            of={chunks().filter(
              (chunk) =>
                chunk.field === 'body' && (chunk.role === 'user' || chunk.role === 'assistant'),
            )}
            key={(chunk) => JSON.stringify([chunk.position, chunk.field, chunk.offset])}
          >
            {(chunk) => (
              <View style={{ gap: 4 }}>
                <If when={chunk().offset === 0}>
                  <Text style={{ ...captionTextStyle, color: C.secondary }}>
                    {chunk().role === 'user' ? tr('You') : tr('Assistant output')}
                  </Text>
                </If>
                <Text style={[{ ...bodyTextStyle, color: C.text }, { userSelect: 'text' }]}>
                  {chunk().text}
                </Text>
              </View>
            )}
          </Each>
          <Each of={pending()} key={(entry) => entry.requestId}>
            {(entry) => (
              <View style={{ gap: 4 }}>
                <Text style={{ ...captionTextStyle, color: C.secondary }}>
                  {tr('Approval on {computer}', { computer: props.root.name })}
                </Text>
                <If
                  when={entry().kind === 'system_permission'}
                  else={
                    <InteractionComposer
                      root={host}
                      sessionId={sessionId}
                      requestId={entry().requestId}
                      confirming={() => {
                        props.writesChanged();
                        return (
                          props.blocked() ||
                          !!failure() ||
                          props.approvals.get(rootId, entry().requestId) !== undefined
                        );
                      }}
                      control={(_, input) =>
                        props.approvals.start(rootId, entry().requestId, input)
                      }
                      focusComposer={() => {}}
                    />
                  }
                >
                  <Text style={{ ...bodyTextStyle, color: C.text }}>
                    {tr('Review this system permission on {computer}.', {
                      computer: props.root.name,
                    })}
                  </Text>
                </If>
              </View>
            )}
          </Each>
          <Each of={retryApprovals()} key={(write) => write.operationId}>
            {(write) => (
              <View style={{ gap: 4 }}>
                <Text style={{ ...captionTextStyle, color: C.secondary }}>
                  {tr('Approval on {computer}', { computer: props.root.name })}
                </Text>
                <InteractionAction
                  label={tr('Retry')}
                  disabled={props.blocked() || !!failure()}
                  onPress={() => void retryApproval(write().input.requestId)}
                />
              </View>
            )}
          </Each>
        </View>
      </Scroll>
      <View style={{ padding: 12, gap: 6 }}>
        <If when={actionError()}>
          <Text style={{ ...bodyTextStyle, color: C.danger }}>{renderText(actionError())}</Text>
        </If>
        <Input
          accessibilityLabel={tr('Message composer')}
          placeholder={tr('Message or run a task…')}
          value={props.draft()}
          onChange={({ value }) => props.edit(value)}
          style={inputTextStyle}
        />
        <InteractionAction
          label={retainedSend() ? tr('Retry message') : tr('Send')}
          primary
          disabled={
            !session() ||
            (!retainedSend() && !props.draft().trim()) ||
            sending() ||
            props.blocked() ||
            !!failure()
          }
          onPress={() => void send()}
        />
      </View>
    </View>
  );
}
