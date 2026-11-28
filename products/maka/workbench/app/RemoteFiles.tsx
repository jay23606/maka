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

import { cleanup, Scroll, signal, Text, View } from 'nsh';
import type { AgentFilePage, WorkspacePath } from '../../../../packages/plugin-sdk/src/index.js';
import type { Input, Output } from './host';
import type { RootClient, RootSubscription } from './rootClient';
import { InteractionAction } from './InteractionComposer';
import { DialogFooter, DialogHeader, ModalDialog } from './ModalDialog';
import { tr } from './locale';
import { createText, errorText, renderText, UiError } from './text';
import { bodyTextStyle, C, codeTextStyle } from './ui';

type FilePart = NonNullable<Output<'agent', 'readFile'>>;
type Folder = { path: WorkspacePath | null; label: string };

export function RemoteFiles(props: { root: RootClient; sessionId: string; close(): void }) {
  const trail = signal<Folder[]>([{ path: null, label: tr('Files') }]);
  const page = signal<AgentFilePage | null>(null);
  const file = signal<{ label: string; content: string } | null>(null);
  const failure = createText();
  const busy = signal(false);
  let current = 0;
  let stream: RootSubscription<FilePart | null> | undefined;

  const discard = () => {
    current++;
    const opened = stream;
    stream = undefined;
    if (opened)
      void opened.close().catch((reason) => console.warn('Could not close remote file:', reason));
  };
  cleanup(discard);

  const readFolder = async (folders: Folder[], more = false) => {
    discard();
    const generation = current;
    trail.set(folders);
    file.set(null);
    failure.set('');
    busy.set(true);
    const previous = more ? page() : null;
    if (!more) page.set(null);
    try {
      const next = await props.root.query('agent', 'listFiles', {
        sessionId: props.sessionId,
        path: folders.at(-1)!.path,
        after: previous?.next ?? null,
      });
      if (generation !== current) return;
      if (previous && next.directoryIdentity !== previous.directoryIdentity)
        throw new UiError('The directory changed. Refresh to reopen it.');
      if (previous) next.entries = [...previous.entries, ...next.entries];
      page.set(next);
    } catch (reason) {
      if (generation === current)
        failure.set(errorText(reason, 'Could not read this file or folder.'));
    } finally {
      if (generation === current) busy.set(false);
    }
  };

  const readFile = async (path: Input<'agent', 'readFile'>['path'], label: string) => {
    discard();
    const generation = current;
    failure.set('');
    busy.set(true);
    try {
      const opened = await props.root.subscribe('readFile', { sessionId: props.sessionId, path });
      if (generation !== current) {
        await opened.close();
        return;
      }
      stream = opened;
      const header = await opened.next();
      if (header?.kind !== 'begin' || header.content.kind !== 'text')
        throw new UiError('This file is unavailable as text.');
      const chunks: Buffer[] = [];
      let bytes = 0;
      for (;;) {
        const part = await opened.next();
        if (generation !== current) return;
        if (part?.kind === 'chunk' && part.offset === bytes) {
          const chunk = Buffer.from(part.data, 'base64');
          bytes += chunk.byteLength;
          if (bytes > header.bytes) throw new UiError('Could not read this file or folder.');
          chunks.push(chunk);
        } else if (
          part?.kind === 'end' &&
          part.bytes === bytes &&
          header.bytes === bytes &&
          part.version === header.version &&
          part.digest === header.digest
        ) {
          file.set({ label, content: Buffer.concat(chunks).toString('utf8') });
          return;
        } else {
          throw new UiError('Could not read this file or folder.');
        }
      }
    } catch (reason) {
      if (generation === current)
        failure.set(errorText(reason, 'Could not read this file or folder.'));
    } finally {
      if (generation === current) {
        discard();
        busy.set(false);
      }
    }
  };
  const label = (path: WorkspacePath) =>
    Buffer.from(path.bytesBase64, 'base64').toString('utf8').split(/[\\/]/).at(-1)!;
  void readFolder(trail());
  return (
    <ModalDialog size="editor" height={560} onCancel={props.close}>
      <DialogHeader title={file()?.label ?? trail().at(-1)!.label} />
      <If when={failure()}>
        <Text style={{ ...bodyTextStyle, color: C.danger }}>{renderText(failure())}</Text>
      </If>
      <If when={busy()}>
        <Text style={{ ...bodyTextStyle, color: C.secondary }}>{tr('Loading…')}</Text>
      </If>
      <Scroll style={{ flex: 1, minHeight: 0 }}>
        <View style={{ gap: 4 }}>
          <If
            when={file()}
            else={
              <Each of={page()?.entries ?? []} key={(entry) => entry.path.bytesBase64}>
                {(entry) => (
                  <InteractionAction
                    label={
                      entry().kind === 'directory' ? label(entry().path) + '/' : label(entry().path)
                    }
                    disabled={busy() || (entry().kind !== 'directory' && entry().kind !== 'file')}
                    onPress={() => {
                      const { path, kind } = entry();
                      if (kind === 'directory')
                        void readFolder([...trail(), { path, label: label(path) }]);
                      else if (kind === 'file') void readFile(path, label(path));
                    }}
                  />
                )}
              </Each>
            }
          >
            <Text style={[{ ...codeTextStyle, color: C.text }, { userSelect: 'text' }]}>
              {file()?.content}
            </Text>
          </If>
          <If when={!file() && page()?.next}>
            <InteractionAction
              label={tr('Load more')}
              disabled={busy()}
              onPress={() => void readFolder(trail(), true)}
            />
          </If>
        </View>
      </Scroll>
      <DialogFooter>
        <If when={file() || trail().length > 1}>
          <InteractionAction
            label={tr('Back')}
            onPress={() => void readFolder(file() ? trail() : trail().slice(0, -1))}
          />
        </If>
        <If when={failure()}>
          <InteractionAction label={tr('Retry')} onPress={() => void readFolder(trail())} />
        </If>
        <InteractionAction label={tr('Close')} onPress={props.close} />
      </DialogFooter>
    </ModalDialog>
  );
}
