# Optional Skydive controls on macOS

The companion can request a launch of the Skydive app bundled with ChatGPT, target its focused text field through macOS Accessibility, report the **system** pointer and send short voice streams to an existing BlackHole 2ch device. This uses public macOS interfaces. It cannot read an agent trace, prove who moved the pointer, confirm model execution or request a task cancellation. Watch the same desktop through your chosen remote protocol to confirm what actually happened.

## Set up on the Mac

1. Verify that ChatGPT includes `/Applications/ChatGPT.app/Contents/Resources/Skydive.app`. In this integration the supported bundle identifier is `com.openai.sky.dive` with Team ID `2DC432GLL2`. The installed bundle may have additional system requirements.
2. Pair RemoteDesktop with this Mac. Confirm the device is an operator with effective Full access. In the local Hub settings enable **Allow remote Skydive**. This is off on first install and upgrade. Enable only for trusted operators. The toggle applies to all eligible operators on this Mac.
3. To dictate text via a focused input, grant Accessibility to the Hub in System Settings. Leave the Mac unlocked. Use the remote desktop to put Skydive in front and select the empty message composer. If a launch request opens no window, bring up Skydive manually. Existing drafts block insertion.
4. For voice, install [BlackHole 2ch](https://github.com/ExistentialAudio/BlackHole) separately and select it as the input for Skydive. Confirm Skydive is listening. **Other apps listening to that input may hear the stream.** The Hub only writes to the device with UID `BlackHole2ch_UID`. It does not install a driver, change system routing, record the Mac microphone, or fall back to speakers. If the input cannot be chosen, use text. Leave a short pause after speaking before release, as stopping discards buffered audio.

To withdraw access, disable the setting locally. Pausing the Hub or closing the full connection stops remote voice. Sending instructions requires a new explicit user action. A failed or uncertain send should be checked in the remote view before trying again.

## Companion contract

The optional endpoint is `POST /v2/skydive` with JSON up to 32 KiB. The mTLS identity must also hold the same active full-scope WebSocket. Viewer and text-helper-only sessions cannot use this endpoint. The generated v2 harness protocol is unchanged. Treat a missing endpoint as unsupported. Application results have `ok` and `code` and are served with `Cache-Control: no-store`.

| Operation | Request and response |
| --- | --- |
| `status` | `installed`, `running`, `accessibility`, `blackHole`, `displayCount`. `notice` (`text`, `buttons`, `canStop`) is what Skydive shows around its composer, such as a usage limit with 「Continue」. When available, `x` and `y` are pixel offsets within `displayId` (string) with `width` and `height`. The position is sampled from the current console. Verify the display and account for scaling, crop and letterboxing before following it. |
| `open` | `OPENED` means macOS accepted the launch request. No window, focus or readiness guarantee. |
| `authorize` | Asks for Accessibility on the Mac. From macOS 27.3 on the system itself asks whether the Hub may control Skydive, and only Skydive (`dialog: true`); asked again after 「Not Now」, or on older systems, System Settings opens with a strip that shows the steps. A void entry of an earlier build is dropped first; nothing is granted remotely. `OPENED` also when it is already granted. |
| `send` | `opId` and the original `text` (1–8192 UTF-8 bytes). The Hub retains up to 256 in-memory device/operation receipts with a content hash. The bounded cache resets on restart. The text goes into the one text area Skydive shows and is submitted with Command-Return, sent to Skydive's process only. `SENT` means the composer emptied afterwards. `FILLED` means it is still there: submit manually. If the effect is unclear, inspect the desktop. |
| `press` | `label` and `text` of `status.notice`. Presses that button if the same message is still shown (numbers may differ), else `CHANGED`. |
| `stop` | Presses Skydive's own stop. |
| `mic.start` | Requires running, signed Skydive and a compatible BlackHole 2ch output. Returns an exclusive `streamId`. |
| `mic.data` | Same stream, increasing `seq` from zero and standard base64 `pcm` for mono 16 kHz S16LE, at most 8,000 decoded bytes. Wrong sequence ends the stream. |
| `mic.stop` | Same `streamId`. No implicit restart. The watchdog also closes on invalid access, lock, app exit, three seconds idle or sixty seconds total. |

## Checks

Build on macOS with the Xcode command line tools installed. The test fixture below only renders to memory. The loopback test uses a temporary Hub and a test adapter.

```sh
cargo test --locked -p hub-core --lib --test m1_e2e skydive
xcrun --sdk macosx clang -fobjc-arc -Wall -Werror -fsanitize=address,undefined \
  crates/hub-core/tests/skydive_fifo.m -framework AppKit -framework Security \
  -framework ApplicationServices -framework CoreAudio -o target/sky-fixture
target/sky-fixture
```

Device acceptance still requires checking the installed Skydive version's actual Accessibility tree, input selection and audio delivery, focus changes, lock and disconnect, multiple display layouts and a real remote session. Verify that existing drafts, other apps and unsupported fields remain untouched.

## Focus and bringing Skydive forward (2026-12-18)

- `status` also answers `focus` when Accessibility is granted and the frontmost app tells where its keyboard is:
  `{kind, x, y, width, height, displayId, displayWidth, displayHeight}`, a rectangle in the pixels of the display it
  is on. `kind` is `caret` (the insertion point), `control` (the focused element) or `window` (only the focused
  window is known). No text and no app name are read. Each Accessibility call has a 0.12 s timeout, so a status poll
  cannot hang on an app that does not answer.
- `send` no longer needs someone at the Mac to click Skydive's field first. When Skydive is running but not in
  front, it is brought forward; when its focused window has exactly one text area (bounded search: depth 7, 240
  nodes, inside the verified process), the keyboard is put there. Every earlier check then still has to pass on the
  field that ends up focused (empty, settable, focused, same process), and anything else is `FOCUS_REQUIRED`.
- Not verified against the real Skydive build: its Accessibility tree, the send-button labels, and whether its
  window has a single text area.

## What the real Skydive looks like on the development Mac (2026-12-18)

Checked after the Hub with this endpoint was installed:

- `open` of `/Applications/ChatGPT.app/Contents/Resources/Skydive.app` returns success, but no process with bundle
  id `com.openai.sky.dive` stays: the only Skydive process is `Skydive Helper` (`com.openai.sky.dive.agent`), run
  from `~/.codex/skydive/Skydive.app/Contents/SharedSupport/SkydiveHelper.app`, started days earlier.
- So `running()` (exactly one `com.openai.sky.dive` at the ChatGPT path) is never true here, `status.running` stays
  false, and the client never enables `send` or the microphone.
- Not known yet, and needed before `send` can work: which process owns the window the user types into (the helper,
  or a short-lived front end), how that window is brought up (the client text mentions a custom hotkey), and its
  Accessibility tree. This has to be looked at on the Mac with Skydive on screen.

## Sending to the real composer (2026-12-25)

- The composer is a non-activating panel (`Skydive Launcher`, layer 104) with one `AXTextArea`. Skydive is never the active app while it shows, and there is no send button. Requiring both is why nothing could be sent before.
- `codex://skydive` takes no text, so the instruction is written through Accessibility.
- A line break written through Accessibility only adds a line; Command-Return as a key event submits.
- `send` first makes sure that the keyboard goes to Skydive and hands it back to the app that had it. If a key was pressed at the Mac within the last three seconds it answers `MAC_IN_USE` and writes nothing.
- After a stop the composer stays on screen but takes nothing: text written there is not shown (the placeholder stays) and Command-Return does not send it; a click or a key sent to its process does not help either. Session > Hide Composer followed by `codex://skydive` does, and takes about two seconds. `send` looks whether the placeholder went away, takes its own text back if not, and does this once.
- The stop is always in the tree as `Stop Skydive`: 24 points wide while Skydive works, 8 at rest. `notice.canStop` is true only for the former.
