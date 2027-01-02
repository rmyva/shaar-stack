// The checks of the CI entry itself.
import assert from 'node:assert/strict';
import test from 'node:test';
import { declared, failure, tooOld } from './verdict.mjs';
import { answer, body, dialog, K1, lastSent, R_ADDR, reqRow, sentCount, settled, view } from './standin.mjs';
import * as state from '../assets/scripts/state.js';
import * as strings from '../assets/scripts/strings/index.js';
import { en } from '../assets/scripts/strings/en.js';
import { he } from '../assets/scripts/strings/he.js';
import { ru } from '../assets/scripts/strings/ru.js';
import { isolate } from '../assets/scripts/dom.js';
import { createConversationScreen } from '../assets/scripts/screens/conversation.js';
import { createAddressesScreen } from '../assets/scripts/screens/addresses.js';
import { createAddContactScreen } from '../assets/scripts/screens/add_contact/screen.js';
import { createRotationScreen } from '../assets/scripts/screens/rotation.js';

const { t } = strings;

function mount(context) {
  const screen = createConversationScreen();
  body.appendChild(screen.element);
  const stop = state.subscribe((value) => screen.update(value));
  context.after(() => {
    stop();
    if (screen.dispose) screen.dispose();
    body.removeChild(screen.element);
  });
  screen.update(state.getState());
  return screen.element;
}

function talkOn(context, address) {
  state.openConversation(address, 'c');
  return mount(context);
}

const byClass = (root, name) => root.find((node) => node.classList.contains(name));
const sendButton = (root) => root.find((node) => node.getAttribute('data-focus') === 'conv:send');
function write(root, text) {
  const box = byClass(root, 'composer-input');
  box.value = text;
  box.dispatch('input');
  return box;
}
const byFocus = (root, focus) => root.find((node) => node.getAttribute('data-focus') === focus);
const contact = (id, status = 'active', name = id) => ({ id, name, state: status, fingerprint: id });
function show(context, factory) {
  const screen = factory();
  body.appendChild(screen.element);
  const stop = state.subscribe((value) => screen.update(value));
  let open = true;
  const close = () => {
    if (!open) return;
    open = false;
    stop();
    if (screen.dispose) screen.dispose();
    body.removeChild(screen.element);
  };
  context.after(close);
  screen.update(state.getState());
  return { root: screen.element, close };
}
const says = (node, text) => node.textContent.includes(text);

function report(counts) {
  const all = Object.assign({ tests: 2, pass: 2, fail: 0, cancelled: 0, skipped: 0, todo: 0 }, counts);
  return Object.entries(all).map(([name, value]) => '# ' + name + ' ' + value + '\n').join('');
}

test('a node below the floor is refused', () => {
  for (const version of ['18.20.4', '20.19.0', '22.11.9']) assert.equal(tooOld(version), true, version);
  for (const version of ['22.12.0', '22.20.1', '23.0.0', '24.1.0']) assert.equal(tooOld(version), false, version);
});

test('only a top-level test call declares a case', () => {
  assert.equal(declared("test('a', f);\r\n  test('b', f);\ncontest('c');\ntest('d', f);\n"), 2);
});

test('a run counts only when every declared case passed', () => {
  assert.equal(failure(2, report({}), 0), null);
  assert.match(failure(0, report({ tests: 0, pass: 0 }), 0), /no test ran/);
  assert.match(failure(2, '', 0), /no test ran/);
  assert.match(failure(2, report({}), 1), /status 1/);
  assert.match(failure(2, report({}), null), /status null/);
  for (const counts of [{ tests: 1, pass: 1 }, { tests: 3, pass: 3 }, { pass: 1, skipped: 1 },
    { pass: 1, todo: 1 }, { pass: 1, fail: 1 }, { pass: 1, cancelled: 1 }]) {
    assert.match(failure(2, report(counts), 0), /2 cases declared/, JSON.stringify(counts));
  }
});

test('live Retry keeps failed A and its id while B stays drafted, in both typing orders', async (context) => {
  for (const [address, typeBeforeRefusal] of [['retry-before', true], ['retry-after', false]]) {
    const root = talkOn(context, address);
    const box = write(root, 'A');
    sendButton(root).click();
    const first = lastSent('send_text');
    assert.equal(first.text, 'A');
    if (typeBeforeRefusal) write(root, 'B');
    await answer(first, { type: 'error', code: 'internal' });
    if (!typeBeforeRefusal) write(root, 'B');
    assert.equal(box.value, 'B');
    const before = sentCount('send_text');
    root.find((node) => node.tag === 'button' && node.textContent === t('common.retry')).click();
    assert.equal(sentCount('send_text'), before + 1, 'the retry sends');
    const repeated = lastSent('send_text');
    assert.equal(repeated.message_id, first.message_id);
    assert.equal(repeated.text, 'A');
    assert.equal(box.value, 'B');
    await answer(repeated, { type: 'message_state', address_id: address, contact_id: 'c', message_id: first.message_id, state: 'queued' });
    sendButton(root).click();
    const next = lastSent('send_text');
    assert.equal(next.text, 'B');
    assert.notEqual(next.message_id, first.message_id);
    await answer(next, { type: 'message_state', address_id: address, contact_id: 'c', message_id: next.message_id, state: 'queued' });
  }
});

test('sliding 1100 short-message snapshots bound cache and DOM and preserve a visible anchor', (context) => {
  const address = 'sliding-page';
  const root = talkOn(context, address);
  const scroller = byClass(root, 'conversation-body');
  const list = byClass(root, 'messages');
  const cache = () => state.getState().conversations[address + ':c'].messages;
  const message = (id) => ({ id: 'slide-' + id, state: 'delivered', direction: 'incoming', text: 'x' });
  for (let start = 0; start <= 950; start += 50) {
    state.applyEvent({
      type: 'conversation', address_id: address, contact_id: 'c',
      messages: Array.from({ length: Math.min(100, 1100 - start) }, (_, at) => message(start + at)), has_more: true,
    });
    assert.equal(list.childNodes.length, cache().length);
    assert.ok(cache().length <= 1000);
  }
  assert.equal(cache().length, 1000);
  const anchor = list.childNodes[100];
  const anchorIndex = () => list.childNodes.indexOf(anchor);
  // Both offsets count from one ancestor, 40 above the scroller, as in the real page.
  scroller.offsetTop = 40;
  Object.defineProperty(anchor, 'offsetTop', { configurable: true, get: () => 40 + anchorIndex() * 10 });
  anchor.offsetHeight = 10;
  scroller.scrollTop = anchorIndex() * 10 - 5;
  scroller.clientHeight = 100;
  scroller.scrollHeight = list.childNodes.length * 10 + 100;
  const priorTop = scroller.scrollTop;
  const priorIndex = anchorIndex();
  state.applyEvent({
    type: 'conversation', address_id: address, contact_id: 'c',
    messages: Array.from({ length: 100 }, (_, at) => message(1000 + at)), has_more: true,
  });
  assert.ok(list.childNodes.includes(anchor));
  assert.equal(priorIndex - anchorIndex(), 50);
  assert.equal(scroller.scrollTop, priorTop - 500);
});

test('a page asked before a message that the core has dropped starts again from the newest page', async () => {
  const address = 'dropped-cursor';
  const row = (id) => ({ id, state: 'delivered', direction: 'incoming', text: id });
  const page = (ids, more) => ({
    type: 'conversation', address_id: address, contact_id: 'c', messages: ids.map(row), has_more: more,
  });
  const cache = () => state.getState().conversations[address + ':c'];
  state.openConversation(address, 'c');
  state.applyEvent(page(['m100', 'm101'], true));
  state.loadConversation(address, 'c', 'm100');
  await answer(lastSent('conversation_page'), page([], false));
  const again = lastSent('conversation_page');
  assert.equal(again.before, undefined, 'the newest page is asked for');
  await answer(again, page(['m102', 'm103'], true));
  assert.deepEqual(cache().messages.map((message) => message.id), ['m102', 'm103']);
  assert.equal(cache().hasMore, true, 'older messages are within reach again');
});

test('UTF-8 byte limit keeps 256 of 257 full-sized messages', () => {
  const address = 'utf8-cache';
  const text = '🙂'.repeat(2048);
  const messages = Array.from({ length: 257 }, (_, at) => ({
    id: 'utf8-' + at, state: 'delivered', direction: 'incoming', text,
  }));
  state.openConversation(address, 'c');
  state.applyEvent({ type: 'conversation', address_id: address, contact_id: 'c', messages, has_more: true });
  const retained = state.getState().conversations[address + ':c'].messages;
  assert.equal(retained.length, 256);
  assert.equal(retained.reduce((sum, message) => sum + new TextEncoder().encode(message.text).length, 0), 2 * 1024 * 1024);
});

test('not-saved stays live through errors, dismissal and language changes', () => {
  const localeTables = { en, ru, he };
  state.dismissNotice();
  state.applyEvent({ type: 'error', code: 'not_saved' });
  assert.deepEqual(state.getState().notice, { code: 'not_saved' });
  state.dismissNotice();
  state.applyEvent({ type: 'error', code: 'internal' });
  assert.deepEqual(state.getState().notice, { code: 'not_saved' });
  for (const language of ['en', 'ru', 'he']) {
    strings.setLanguage(language);
    state.setUiLanguage(language);
    assert.equal(strings.describeError('not_saved'), localeTables[language]['error.not_saved'], language);
    assert.equal(strings.describeError('rotation_unavailable'), localeTables[language]['error.rotation_unavailable'], language);
  }
  strings.setLanguage('en');
  state.setUiLanguage('en');
});

test('sending empties the box at once, a refusal returns to an empty box and Retry keeps the failed text', async (context) => {
  state.applyEvent({ type: 'contacts', address_id: 'send-box', contacts: [contact('c', 'active', 'Ada')] });
  state.openConversation('send-box', 'c');
  const { root } = show(context, createConversationScreen);
  const box = write(root, 'hello');
  sendButton(root).click();
  const first = lastSent('send_text');
  assert.equal(first.text, 'hello');
  assert.equal(box.value, '');
  write(root, 'how');
  await answer(first, { type: 'error', code: 'internal' });
  assert.equal(box.value, 'how');
  root.find((node) => node.tag === 'button' && node.textContent === t('common.retry')).click();
  const retry = lastSent('send_text');
  assert.equal(retry.text, 'hello');
  assert.equal(retry.message_id, first.message_id);
  assert.equal(box.value, 'how');
  await answer(retry, { type: 'message_state', address_id: 'send-box', contact_id: 'c', message_id: retry.message_id, state: 'queued' });
  await settled();
  assert.equal(box.value, 'how');
  write(root, 'second');
  sendButton(root).click();
  const second = lastSent('send_text');
  assert.equal(box.value, '');
  await answer(second, { type: 'error', code: 'internal' });
  assert.equal(box.value, 'second');
  root.find((node) => node.tag === 'button' && node.textContent === t('common.retry')).click();
  const again = lastSent('send_text');
  assert.equal(again.text, 'second');
  assert.equal(again.message_id, second.message_id);
  await answer(again, { type: 'message_state', address_id: 'send-box', contact_id: 'c', message_id: again.message_id, state: 'queued' });
  await settled();
  assert.equal(box.value, '');
});

test('an unsent draft survives leaving the conversation and a move, and goes with the contact', (context) => {
  state.applyEvent({ type: 'contacts', address_id: 'draft-keep', contacts: [contact('7', 'active', 'Ada')] });
  state.openConversation('draft-keep', '7');
  const first = show(context, createConversationScreen);
  write(first.root, 'still typing');
  first.close();
  state.navigate('contacts');
  state.openConversation('draft-keep', '7');
  const second = show(context, createConversationScreen);
  assert.equal(byClass(second.root, 'composer-input').value, 'still typing');
  second.close();
  state.applyEvent({ type: 'contact_moved', from_address_id: 'draft-keep', to_address_id: 'draft-keep9', contact_id: '7' });
  state.openConversation('draft-keep9', '7');
  const moved = show(context, createConversationScreen);
  assert.equal(byClass(moved.root, 'composer-input').value, 'still typing');
  moved.close();
  state.applyEvent({ type: 'contacts', address_id: 'draft-keep9', contacts: [] });
  state.openConversation('draft-keep9', '7');
  const gone = show(context, createConversationScreen);
  assert.equal(byClass(gone.root, 'composer-input').value, '');
});

test('a retry empties the box at once, and a late refusal does not cover a newer draft', async (context) => {
  state.applyEvent({ type: 'contacts', address_id: 'late', contacts: [contact('c', 'active', 'Ada')] });
  state.openConversation('late', 'c');
  const first = show(context, createConversationScreen);
  const box = write(first.root, 'one');
  sendButton(first.root).click();
  await answer(lastSent('send_text'), { type: 'error', code: 'internal' });
  assert.equal(box.value, 'one');
  first.root.find((node) => node.tag === 'button' && node.textContent === t('common.retry')).click();
  assert.equal(box.value, '');
  const pending = lastSent('send_text');
  first.close();
  state.navigate('contacts');
  state.openConversation('late', 'c');
  const second = show(context, createConversationScreen);
  write(second.root, 'newer');
  await answer(pending, { type: 'error', code: 'internal' });
  await settled();
  second.close();
  state.navigate('contacts');
  state.openConversation('late', 'c');
  const third = show(context, createConversationScreen);
  assert.equal(byClass(third.root, 'composer-input').value, 'newer');
});

test('a draft survives a move that is announced after the list without the contact', (context) => {
  state.applyEvent({ type: 'contacts', address_id: 'late-move', contacts: [contact('m', 'active', 'Ada')] });
  state.openConversation('late-move', 'm');
  const first = show(context, createConversationScreen);
  write(first.root, 'on the way');
  first.close();
  state.navigate('contacts');
  state.applyEvent({ type: 'contacts', address_id: 'late-move', contacts: [] });
  state.applyEvent({ type: 'contact_moved', from_address_id: 'late-move', to_address_id: 'late-move9', contact_id: 'm' });
  state.openConversation('late-move9', 'm');
  const moved = show(context, createConversationScreen);
  assert.equal(byClass(moved.root, 'composer-input').value, 'on the way');
});

test('an address card shows its contact count and removal names the address', async (context) => {
  context.after(() => { strings.setLanguage('en'); state.setUiLanguage('en'); });
  state.applyEvent({
    type: 'addresses',
    addresses: [{ id: 'card-a', name: 'Home', state: 'stopped' }, { id: 'card-b', name: 'Work', state: 'serving' }],
  });
  state.applyEvent({ type: 'contacts', address_id: 'card-a', contacts: [contact('1'), contact('2')] });
  state.applyEvent({ type: 'contacts', address_id: 'card-b', contacts: [] });
  const { root } = show(context, createAddressesScreen);
  const card = (id) => root.find((node) => node.dataset && node.dataset.card === 'address:' + id);
  assert.ok(says(card('card-a'), t('addresses.contact_count', { count: 2 })));
  assert.ok(says(card('card-b'), t('addresses.contact_count', { count: 0 })));
  for (const language of ['en', 'ru', 'he']) {
    strings.setLanguage(language);
    state.setUiLanguage(language);
    const bodyText = t('addresses.confirm.remove.body', { name: isolate('Home') });
    assert.ok(bodyText.includes('Home') && !bodyText.includes('{name}'));
    byFocus(root, 'address:card-a:remove').click();
    assert.ok(says(dialog, bodyText));
    dialog.find((node) => node.tag === 'button' && node.textContent === t('common.cancel')).click();
    await settled();
  }
  state.applyEvent({ type: 'contacts', address_id: 'card-a', contacts: [contact('1')] });
  assert.ok(says(card('card-a'), t('addresses.contact_count', { count: 1 })));
});

test('an opened request key stays open across a state push', async (context) => {
  state.applyEvent({ type: 'addresses', addresses: [{ id: R_ADDR, name: 'Home', state: 'serving' }] });
  const { root } = show(context, createAddressesScreen);
  await answer(lastSent('requests_read'), view([reqRow(K1)]));
  const details = byClass(root, 'request-details');
  details.open = true;
  details.dispatch('toggle');
  state.applyEvent({ type: 'contacts', address_id: R_ADDR, contacts: [] });
  const after = byClass(root, 'request-details');
  assert.ok(after);
  assert.notEqual(after.getAttribute('open'), null);
});

test('open address lists on rotation and add-contact survive a state push', (context) => {
  context.after(() => state.setImported({ status: 'idle', code: null, fingerprint: null, error: null }));
  state.applyEvent({ type: 'rotations', items: [] });
  state.setRotationStart({ addressId: null, status: 'idle', code: null });
  state.setRotation(Object.assign({}, state.getState().rotation, { addressId: null }));
  state.setSelectedAddress('keep-list');
  state.applyEvent({
    type: 'addresses',
    addresses: [{ id: 'keep-list', name: 'Home', state: 'serving' }, { id: 'keep-list9', name: 'Work', state: 'serving' }],
  });
  state.applyEvent({ type: 'contacts', address_id: 'keep-list', contacts: [contact('1'), contact('2')] });
  const { root } = show(context, createRotationScreen);
  const select = byFocus(root, 'rotation:address');
  const field = select.parentNode;
  const options = Array.from(select.childNodes);
  const fieldPuts = field.inserted.length;
  const selectPuts = select.inserted.length;
  state.applyEvent({ type: 'contacts', address_id: 'keep-list', contacts: [contact('1'), contact('2')] });
  assert.equal(byFocus(root, 'rotation:address'), select);
  assert.equal(select.parentNode, field);
  assert.ok(root.find((node) => node === field));
  assert.equal(field.inserted.length, fieldPuts);
  assert.equal(select.inserted.length, selectPuts);
  options.forEach((option, at) => assert.equal(select.childNodes[at], option));
  const box = byFocus(root, 'rotation:contact:1');
  box.checked = true;
  box.dispatch('change');
  const radio = byFocus(root, 'rotation:mode:partition');
  radio.checked = true;
  radio.dispatch('change');
  const group = byFocus(root, 'rotation:group:1');
  const row = group.parentNode;
  const groupOptions = Array.from(group.childNodes);
  const rowPuts = row.inserted.length;
  const groupPuts = group.inserted.length;
  state.applyEvent({ type: 'contacts', address_id: 'keep-list', contacts: [contact('1'), contact('2')] });
  assert.equal(byFocus(root, 'rotation:group:1'), group);
  assert.equal(group.parentNode, row);
  assert.ok(root.find((node) => node === row));
  assert.equal(row.inserted.length, rowPuts);
  assert.equal(group.inserted.length, groupPuts);
  groupOptions.forEach((option, at) => assert.equal(group.childNodes[at], option));
  state.setImported({ status: 'idle', code: null, fingerprint: null, error: null });
  state.applyEvent({
    type: 'addresses',
    addresses: [{ id: 'add-a', name: 'Home', state: 'serving' }, { id: 'add-b', name: 'Work', state: 'serving' }],
  });
  const added = show(context, createAddContactScreen);
  state.setImported({ status: 'ready', code: 'shaar-one', fingerprint: 'f', error: null });
  const addSelect = byFocus(added.root, 'add:address');
  const addField = addSelect.parentNode;
  const addOptions = Array.from(addSelect.childNodes);
  const addFieldPuts = addField.inserted.length;
  const addSelectPuts = addSelect.inserted.length;
  state.applyEvent({ type: 'contacts', address_id: 'add-a', contacts: [] });
  assert.equal(byFocus(added.root, 'add:address'), addSelect);
  assert.equal(addSelect.parentNode, addField);
  assert.ok(added.root.find((node) => node === addField));
  assert.equal(addField.inserted.length, addFieldPuts);
  assert.equal(addSelect.inserted.length, addSelectPuts);
  addOptions.forEach((option, at) => assert.equal(addSelect.childNodes[at], option));
});
