import { applyEvent, command, getState, setImported, setRoute, setSelectedAddress } from '../../state.js';
import { request } from '../../bridge.js';
import { t } from '../../strings/index.js';
import {
  announce,
  button,
  clear,
  el,
  emptyPanel,
  errorPanel,
  loadingPanel,
  monoText,
  paint,
  screenTitle,
} from '../../dom.js';
import { createScanner, frameGrabber } from './scanner.js';

const SCAN_FAILURES = {
  'no_camera': 'scan.no_camera',
  'denied': 'scan.denied',
  'busy': 'scan.busy',
  'failed': 'scan.failed',
  'timeout': 'scan.timeout',
};

export function createAddContactScreen() {
  const root = el('section', { class: 'screen screen-add-contact' });
  let started = false;
  let codeDraft = '';
  let nameDraft = '';
  let addressChoice = null;
  let checkBusy = false;
  let checkError = null;
  let pickWait = null;
  let addBusy = false;
  let addError = null;

  /* Kept across renders: a select that leaves the page closes its open list. */
  const importedCard = el('div', { class: 'card imported-card' });
  const addressLabel = el('label', { class: 'field-label', for: 'add-contact-address' });
  const addressSelect = el('select', {
    id: 'add-contact-address',
    class: 'select-input',
    'data-focus': 'add:address',
    onChange: (event) => { addressChoice = event.target.value; },
  });
  const addressField = el('div', { class: 'field' }, [addressLabel, addressSelect]);

  /* Puts `desired` children into `parent` in order; a child already in its place stays attached. */
  function placeNodes(parent, desired) {
    const keep = new Set(desired);
    for (let child = parent.firstChild; child;) {
      const next = child.nextSibling;
      if (!keep.has(child)) parent.removeChild(child);
      child = next;
    }
    let cursor = parent.firstChild;
    for (const node of desired) {
      if (node === cursor) {
        cursor = cursor.nextSibling;
        continue;
      }
      parent.insertBefore(node, cursor);
    }
  }

  /* The address picker: options are replaced only when the addresses themselves changed. */
  function updateAddressPicker(items, chosen) {
    addressLabel.textContent = t('add_contact.address_label');
    const same = addressSelect.childNodes.length === items.length
      && items.every((address, at) => addressSelect.childNodes[at].value === address.id);
    if (!same) {
      clear(addressSelect);
      for (const address of items) addressSelect.appendChild(el('option', { value: address.id, dir: 'auto' }));
    }
    items.forEach((address, at) => {
      const text = address.name || t('common.unknown');
      if (addressSelect.childNodes[at].textContent !== text) addressSelect.childNodes[at].textContent = text;
    });
    if (addressSelect.value !== chosen) addressSelect.value = chosen;
  }

  // One element for all renders, so that the picture keeps playing.
  const video = el('video', { class: 'scan-view', autoplay: true, playsinline: true });
  video.muted = true;
  const scanner = createScanner({
    video,
    grab: frameGrabber(video, el('canvas')),
    onChange: () => render(getState()),
    onFound: (event) => {
      codeDraft = event.code || codeDraft;
      applyEvent(event);
      announce(t('add_contact.checked'));
    },
  });

  function scanCamera() {
    if (checkBusy) return;
    checkError = null;
    forgetImported();
    scanner.start();
  }

  function renderScan() {
    const status = scanner.status;
    if (status === 'idle') return null;
    if (status === 'refused') return errorPanel(scanner.code, scanCamera);
    if (status !== 'starting' && status !== 'scanning') {
      return el('div', { class: 'panel panel-error', role: 'alert' }, [
        el('p', { class: 'panel-text error-text', text: t(SCAN_FAILURES[status]) }),
        button(t('common.retry'), { variant: 'secondary', icon: 'retry', onClick: scanCamera }),
      ]);
    }
    video.setAttribute('aria-label', t('scan.preview'));
    return el('div', { class: 'card scan-card' }, [
      status === 'starting' ? loadingPanel(t('scan.starting')) : null,
      video,
      el('p', { class: 'hint-text', text: t('scan.hint') }),
      el('div', { class: 'card-actions' }, [
        button(t('scan.stop'), { variant: 'secondary', focus: 'add:scan-stop', onClick: () => scanner.stop() }),
      ]),
    ]);
  }

  function codeOf(error) {
    return error && error.code ? error.code : 'internal';
  }

  /* A checked code is offered only while the box still holds it. */
  function forgetImported() {
    addError = null;
    const imported = getState().imported;
    if (imported && imported.status !== 'idle') {
      setImported({ status: 'idle', code: null, fingerprint: null, error: null });
    }
  }

  function fillErrorSlot(slot, entry, retry) {
    clear(slot);
    if (!entry) return;
    if (entry.text) {
      slot.appendChild(el('div', { class: 'panel panel-error', role: 'alert' }, [
        el('p', { class: 'panel-text error-text', text: entry.text }),
      ]));
    } else {
      slot.appendChild(errorPanel(entry.code, retry));
    }
  }

  function checkCode() {
    if (checkBusy) return;
    scanner.stop();
    checkError = null;
    forgetImported();
    const code = codeDraft.trim();
    if (!code) {
      checkError = { code: 'invalid_share_code', retry: checkCode };
      render(getState());
      return;
    }
    checkBusy = true;
    render(getState());
    request({ cmd: 'share_import', code }).then((event) => {
      checkBusy = false;
      // The screen may be gone, or the box may hold another code by now.
      if (!root.isConnected) return;
      if (codeDraft.trim() === code) {
        applyEvent(event);
        announce(t('add_contact.checked'));
      }
      render(getState());
    }).catch((error) => {
      checkBusy = false;
      if (codeDraft.trim() === code) checkError = { code: codeOf(error), retry: checkCode };
      render(getState());
    });
  }

  function pickPicture() {
    if (checkBusy) return;
    scanner.stop();
    checkError = null;
    forgetImported();
    checkBusy = true;
    render(getState());
    // The core shows the file dialog and the user takes any time; leaving the screen ends
    // the wait.
    const wait = new AbortController();
    pickWait = wait;
    request({ cmd: 'share_pick_picture' }, wait.signal).then((event) => {
      checkBusy = false;
      codeDraft = event.code || codeDraft;
      applyEvent(event);
      announce(t('add_contact.checked'));
      render(getState());
    }).catch((error) => {
      checkBusy = false;
      if (wait.signal.aborted) return;
      const code = codeOf(error);
      // Closing the dialog is a choice, not a failure.
      if (code !== 'dialog_cancelled') checkError = { code, retry: pickPicture };
      render(getState());
    });
  }

  function addContact() {
    if (addBusy) return;
    const state = getState();
    const imported = state.imported || {};
    const addresses = state.addresses && Array.isArray(state.addresses.items) ? state.addresses.items : [];
    if (imported.status !== 'ready' || !imported.code) return;
    const name = nameDraft.trim();
    if (!name) {
      addError = { text: t('add_contact.name_required') };
      render(getState());
      return;
    }
    if (Array.from(name).length > 64) {
      addError = { text: t('add_contact.name_too_long') };
      render(getState());
      return;
    }
    let addressId = addressChoice;
    if (!addresses.some((item) => item.id === addressId)) addressId = addresses.length ? addresses[0].id : null;
    if (!addressId) {
      addError = { code: 'unknown_address' };
      render(getState());
      return;
    }
    addBusy = true;
    addError = null;
    render(getState());
    command({ cmd: 'contact_add', address_id: addressId, code: imported.code, name }).then(() => {
      addBusy = false;
      setSelectedAddress(addressId);
      setRoute('contacts', {});
      announce(t('add_contact.added'));
    }).catch((error) => {
      addBusy = false;
      addError = { code: codeOf(error) };
      render(getState());
    });
  }

  function renderImported(items, state, imported) {
    const children = [];
    children.push(el('h3', { class: 'field-label', text: t('add_contact.fingerprint_label') }));
    children.push(monoText('p', imported.fingerprint || '', 'fingerprint'));
    children.push(el('p', { class: 'hint-text', text: t('add_contact.fingerprint_hint') }));
    const errorSlot = el('div', { class: 'add-error-slot' });
    const nameId = 'add-contact-name';
    const nameInput = el('input', {
      id: nameId,
      class: 'text-input',
      type: 'text',
      dir: 'auto',
      autocomplete: 'off',
      spellcheck: 'false',
      maxlength: 64,
      'data-focus': 'add:name',
      onInput: (event) => {
        nameDraft = event.target.value;
        if (addError && addError.text) {
          addError = null;
          fillErrorSlot(errorSlot, null, null);
        }
      },
    });
    nameInput.value = nameDraft;
    children.push(el('div', { class: 'field' }, [
      el('label', { class: 'field-label', for: nameId, text: t('add_contact.name_label') }),
      nameInput,
    ]));
    if (items.length === 0) {
      if (state.addresses && state.addresses.status === 'loading') children.push(loadingPanel(t('addresses.loading')));
      else children.push(emptyPanel(t('add_contact.no_addresses')));
    } else {
      updateAddressPicker(items, addressChoice);
      children.push(addressField);
      children.push(el('div', { class: 'card-actions' }, [
        button(addBusy ? t('common.working') : t('add_contact.confirm'), {
          variant: 'primary',
          icon: 'plus',
          focus: 'add:confirm',
          busy: addBusy,
          onClick: () => addContact(),
        }),
      ]));
    }
    children.push(errorSlot);
    fillErrorSlot(errorSlot, addError, () => addContact());
    placeNodes(importedCard, children);
    return importedCard;
  }

  function render(state) {
    const imported = state.imported || { status: 'idle' };
    const addresses = state.addresses || { status: 'loading', items: [] };
    const items = Array.isArray(addresses.items) ? addresses.items : [];
    if (!items.some((item) => item.id === addressChoice)) {
      addressChoice = items.some((item) => item.id === state.selectedAddressId)
        ? state.selectedAddressId
        : (items.length ? items[0].id : null);
    }
    paint(root, () => {
      const children = [screenTitle(t('screen.add_contact.title'))];
      const codeId = 'add-contact-code';
      const codeArea = el('textarea', {
        id: codeId,
        class: 'text-area',
        rows: 2,
        dir: 'ltr',
        autocomplete: 'off',
        spellcheck: 'false',
        'data-focus': 'add:code',
        onInput: (event) => {
          codeDraft = event.target.value;
          forgetImported();
          scanner.stop();
        },
      });
      codeArea.value = codeDraft;
      const codeCard = el('div', { class: 'card' }, [
        el('div', { class: 'field' }, [
          el('label', { class: 'field-label', for: codeId, text: t('add_contact.code_label') }),
          codeArea,
          el('p', { class: 'hint-text', text: t('add_contact.code_hint') }),
        ]),
        el('div', { class: 'card-actions' }, [
          button(checkBusy ? t('common.working') : t('add_contact.check'), {
            variant: 'primary',
            icon: 'check',
            focus: 'add:check',
            busy: checkBusy,
            onClick: () => checkCode(),
          }),
          button(t('add_contact.pick_picture'), {
            variant: 'secondary',
            icon: 'plus',
            focus: 'add:picture',
            busy: checkBusy,
            onClick: () => pickPicture(),
          }),
          button(t('scan.button'), {
            variant: 'secondary',
            icon: 'plus',
            focus: 'add:scan',
            busy: checkBusy || scanner.status === 'starting' || scanner.status === 'scanning',
            onClick: () => scanCamera(),
          }),
        ]),
      ]);
      children.push(codeCard);
      const scan = renderScan();
      if (scan) children.push(scan);
      if (checkBusy) children.push(loadingPanel(t('common.loading')));
      if (checkError) children.push(errorPanel(checkError.code, checkError.retry));
      if (imported.status === 'ready') children.push(renderImported(items, state, imported));
      placeNodes(root, children);
    });
  }

  return {
    element: root,
    update(state) {
      if (!started) {
        started = true;
        if (state.imported && state.imported.status !== 'idle') {
          forgetImported();
          return;
        }
      }
      render(state);
    },
    dispose() {
      if (pickWait) pickWait.abort();
      scanner.dispose();
    },
  };
}
