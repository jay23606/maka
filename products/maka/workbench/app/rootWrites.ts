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

import { randomUUID } from 'crypto';
import type { Input, Output } from './host';

export type RootWriteMethod = 'create' | 'send' | 'respond';

export type RootWrite<M extends RootWriteMethod> = Readonly<{
  rootId: string;
  operationId: string;
  method: M;
  input: Input<'agent', M>;
}>;

export type RootMutationReply<M extends RootWriteMethod> =
  | { kind: 'returned'; value: Output<'agent', M> }
  | { kind: 'rejected'; error: string };

export function rootWrite<M extends RootWriteMethod>(
  rootId: string,
  method: M,
  input: Input<'agent', M>,
): RootWrite<M> {
  return { rootId, operationId: randomUUID(), method, input };
}

/** Owned by the Workbench so revisiting a pane or reconnecting retains the original intent. */
export function createRootWrites<M extends RootWriteMethod>(
  method: M,
  dispatch: (write: RootWrite<M>) => Promise<RootMutationReply<M>>,
  changed: () => void,
) {
  const pending = new Map<string, RootWrite<M>>();
  const running = new Map<RootWrite<M>, Promise<Output<'agent', M>>>();
  const key = (rootId: string, scope: string) => JSON.stringify([rootId, scope]);

  const run = (scope: string, write: RootWrite<M>) => {
    const existing = running.get(write);
    if (existing) return existing;
    const slot = key(write.rootId, scope);
    const result = (async () => {
      const reply = await dispatch(write);
      pending.delete(slot);
      if (reply.kind === 'rejected') throw new Error(reply.error);
      return reply.value;
    })().finally(() => {
      running.delete(write);
      changed();
    });
    running.set(write, result);
    changed();
    return result;
  };

  return {
    get: (rootId: string, scope: string) => pending.get(key(rootId, scope)),
    all: () => [...pending.values()],
    running: (write: RootWrite<M>) => running.has(write),
    start(rootId: string, scope: string, input: Input<'agent', M>) {
      const slot = key(rootId, scope);
      if (pending.has(slot))
        throw new Error('An operation in this scope is awaiting confirmation.');
      const write = rootWrite(rootId, method, input);
      pending.set(slot, write);
      return run(scope, write);
    },
    retry(rootId: string, scope: string) {
      const write = pending.get(key(rootId, scope));
      if (!write) throw new Error('No operation in this scope is awaiting confirmation.');
      return run(scope, write);
    },
  };
}

export type RootWrites<M extends RootWriteMethod> = ReturnType<typeof createRootWrites<M>>;
