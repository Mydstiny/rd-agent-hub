// Public macOS APIs only. The screen/pointer and Skydive are not a harness event feed.
#import <AppKit/AppKit.h>
#import <ApplicationServices/ApplicationServices.h>
#import <CoreAudio/CoreAudio.h>
#import <Security/Security.h>
#import <stdatomic.h>
#import <dlfcn.h>
#import <os/log.h>
#import <unistd.h>

static NSString *const bundle = @"com.openai.sky.dive";
static NSString *const host = @"/Applications/ChatGPT.app";
static NSString *const installation = @"/Applications/ChatGPT.app/Contents/Resources/Skydive.app";

static bool unlocked(void) {
    NSDictionary *session = CFBridgingRelease(CGSessionCopyCurrentDictionary());
    return session && [session[(__bridge NSString *)kCGSessionOnConsoleKey] boolValue]
        && [session[(__bridge NSString *)kCGSessionLoginDoneKey] boolValue]
        && [session[(__bridge NSString *)kCGSessionUserIDKey] unsignedIntValue] == getuid()
        && ![session[@"CGSSessionScreenIsLocked"] boolValue];
}

// Bind the static app before launch and the running process before interacting with its AX tree.
static bool signedSkydive(pid_t pid) {
    SecRequirementRef req = NULL;
    CFStringRef requirement = CFSTR("anchor apple generic and identifier \"com.openai.sky.dive\" and certificate leaf[subject.OU] = \"2DC432GLL2\"");
    if (SecRequirementCreateWithString(requirement, kSecCSDefaultFlags, &req) != errSecSuccess) return false;
    bool valid = false;
    if (pid > 0) {
        SecCodeRef code = NULL;
        NSDictionary *attrs = @{(__bridge NSString *)kSecGuestAttributePid: @(pid)};
        if (SecCodeCopyGuestWithAttributes(NULL, (__bridge CFDictionaryRef)attrs, kSecCSDefaultFlags, &code) == errSecSuccess) {
            valid = SecCodeCheckValidity(code, kSecCSDefaultFlags, req) == errSecSuccess;
            CFRelease(code);
        }
    } else {
        SecStaticCodeRef code = NULL;
        NSURL *url = [NSURL fileURLWithPath:installation];
        if (SecStaticCodeCreateWithPath((__bridge CFURLRef)url, kSecCSDefaultFlags, &code) == errSecSuccess) {
            valid = SecStaticCodeCheckValidity(code, kSecCSStrictValidate, req) == errSecSuccess;
            CFRelease(code);
        }
    }
    CFRelease(req);
    return valid;
}

// ChatGPT runs Skydive from inside itself or, in newer versions, from a copy it keeps in the user's Codex
// folder. Whoever talks to it checks its signature as well (`signedSkydive`).
static bool knownPlace(NSString *path) {
    return [path isEqualToString:installation]
        || ([path hasPrefix:[NSHomeDirectory() stringByAppendingString:@"/"]]
            && [path hasSuffix:@"/skydive/Skydive.app"]);
}

static NSRunningApplication *running(void) {
    NSArray<NSRunningApplication *> *apps = [NSRunningApplication runningApplicationsWithBundleIdentifier:bundle];
    NSRunningApplication *app = apps.firstObject;
    if (apps.count != 1 || app.terminated || !knownPlace(app.bundleURL.path)) return nil;
    return app;
}

int32_t rd_sky_available(void) {
    @autoreleasepool {
        pid_t pid = running().processIdentifier;
        return pid > 0 && unlocked() && signedSkydive(pid) ? pid : 0;
    }
}

static AudioDeviceID blackHole(void) {
    CFStringRef uid = CFSTR("BlackHole2ch_UID");
    AudioDeviceID id = kAudioObjectUnknown;
    AudioObjectPropertyAddress address = {
        kAudioHardwarePropertyTranslateUIDToDevice, kAudioObjectPropertyScopeGlobal, 0
    };
    UInt32 size = sizeof(id);
    if (AudioObjectGetPropertyData(kAudioObjectSystemObject, &address, sizeof(uid), &uid, &size, &id) != noErr
        || id == kAudioObjectUnknown) return kAudioObjectUnknown;
    address.mSelector = kAudioDevicePropertyDeviceUID;
    CFStringRef actual = NULL;
    size = sizeof(actual);
    if (AudioObjectGetPropertyData(id, &address, 0, NULL, &size, &actual) != noErr || !actual)
        return kAudioObjectUnknown;
    bool matches = CFEqual(actual, uid);
    CFRelease(actual);
    return matches ? id : kAudioObjectUnknown;
}

typedef struct {
    bool installed, running, accessibility, blackHole;
    uint32_t displayCount, displayId, x, y, width, height;
    // Where the keyboard is in the frontmost app: 1 the caret, 2 the focused control, 3 its window; 0 unknown.
    // A rectangle in the pixels of the display it is on, never text or the app's name.
    uint32_t focusKind, focusDisplayId, focusX, focusY, focusWidth, focusHeight, focusDisplayWidth, focusDisplayHeight;
} RDStatus;

static id attr(id element, CFStringRef key);

static bool isElement(id value) {
    return value && CFGetTypeID((__bridge CFTypeRef)value) == AXUIElementGetTypeID();
}

static bool frameOf(id element, CGRect *out) {
    id position = attr(element, kAXPositionAttribute);
    id size = attr(element, kAXSizeAttribute);
    if (!position || !size || CFGetTypeID((__bridge CFTypeRef)position) != AXValueGetTypeID()
        || CFGetTypeID((__bridge CFTypeRef)size) != AXValueGetTypeID()) return false;
    CGPoint p = CGPointZero;
    CGSize s = CGSizeZero;
    if (!AXValueGetValue((__bridge AXValueRef)position, kAXValueCGPointType, &p)
        || !AXValueGetValue((__bridge AXValueRef)size, kAXValueCGSizeType, &s)) return false;
    if (!(s.width >= 1) || !(s.height >= 1)) return false;
    *out = CGRectMake(p.x, p.y, s.width, s.height);
    return true;
}

static bool caretOf(id element, CGRect *out) {
    id range = attr(element, kAXSelectedTextRangeAttribute);
    if (!range || CFGetTypeID((__bridge CFTypeRef)range) != AXValueGetTypeID()) return false;
    CFTypeRef bounds = NULL;
    if (AXUIElementCopyParameterizedAttributeValue((__bridge AXUIElementRef)element,
            kAXBoundsForRangeParameterizedAttribute, (__bridge CFTypeRef)range, &bounds) != kAXErrorSuccess || !bounds)
        return false;
    CGRect r = CGRectZero;
    bool ok = CFGetTypeID(bounds) == AXValueGetTypeID() && AXValueGetValue((AXValueRef)bounds, kAXValueCGRectType, &r);
    CFRelease(bounds);
    // An empty selection has a caret of no width; a field that reports no geometry answers with a zero rect.
    if (!ok || !(r.size.height >= 1) || (r.origin.x == 0 && r.origin.y == 0)) return false;
    if (r.size.width < 1) r.size.width = 1;
    *out = r;
    return true;
}

// Read-only, with a short timeout: a status poll must not hang on an app that does not answer Accessibility.
static void readFocus(RDStatus *out) {
    if (!out->accessibility) return;
    id system = CFBridgingRelease(AXUIElementCreateSystemWide());
    if (!system) return;
    AXUIElementSetMessagingTimeout((__bridge AXUIElementRef)system, 0.12);
    id app = attr(system, kAXFocusedApplicationAttribute);
    if (!isElement(app)) return;
    AXUIElementSetMessagingTimeout((__bridge AXUIElementRef)app, 0.12);
    CGRect rect = CGRectZero;
    uint32_t kind = 0;
    id element = attr(app, kAXFocusedUIElementAttribute);
    if (isElement(element)) {
        if (caretOf(element, &rect)) kind = 1;
        else if (frameOf(element, &rect)) kind = 2;
    }
    if (!kind) {
        id window = attr(app, kAXFocusedWindowAttribute);
        if (isElement(window) && frameOf(window, &rect)) kind = 3;
    }
    if (!kind) return;
    CGDirectDisplayID display = 0;
    uint32_t found = 0;
    CGPoint centre = CGPointMake(CGRectGetMidX(rect), CGRectGetMidY(rect));
    if (CGGetDisplaysWithPoint(centre, 1, &display, &found) != kCGErrorSuccess || !found) return;
    CGRect bounds = CGDisplayBounds(display);
    uint32_t width = (uint32_t)CGDisplayPixelsWide(display);
    uint32_t height = (uint32_t)CGDisplayPixelsHigh(display);
    CGRect shown = CGRectIntersection(rect, bounds);
    if (CGRectIsEmpty(bounds) || !width || !height || CGRectIsNull(shown) || !(shown.size.height >= 1)) return;
    double sx = width / bounds.size.width, sy = height / bounds.size.height;
    out->focusKind = kind;
    out->focusDisplayId = display;
    out->focusDisplayWidth = width;
    out->focusDisplayHeight = height;
    out->focusX = MIN(width - 1, (uint32_t)((shown.origin.x - bounds.origin.x) * sx));
    out->focusY = MIN(height - 1, (uint32_t)((shown.origin.y - bounds.origin.y) * sy));
    out->focusWidth = MAX(1u, MIN(width - out->focusX, (uint32_t)(shown.size.width * sx)));
    out->focusHeight = MAX(1u, MIN(height - out->focusY, (uint32_t)(shown.size.height * sy)));
}

// Whether macOS lets the Hub control Skydive. Since 27.3 that is allowed per app, and AXIsProcessTrusted is true as
// soon as any app is; the option naming the app is looked up, because older systems do not have it.
static bool trusted(void) {
    CFStringRef const *target = dlsym(RTLD_DEFAULT, "kAXTrustedCheckOptionTargetBundleIdentifier");
    if (!target || !*target) return AXIsProcessTrusted();
    return AXIsProcessTrustedWithOptions((__bridge CFDictionaryRef)@{(__bridge id)*target: bundle});
}

bool rd_sky_status(RDStatus *out) {
    @autoreleasepool {
        if (!unlocked()) return false;
        out->installed = [NSFileManager.defaultManager fileExistsAtPath:installation];
        out->running = running() != nil;
        out->accessibility = trusted();
        out->blackHole = blackHole() != kAudioObjectUnknown;
        readFocus(out);
        CGEventRef event = CGEventCreate(NULL);
        if (event == NULL) return true;
        CGPoint point = CGEventGetLocation(event);
        CFRelease(event);
        CGDirectDisplayID display = 0;
        uint32_t found = 0;
        if (CGGetActiveDisplayList(0, NULL, &out->displayCount) != kCGErrorSuccess ||
            CGGetDisplaysWithPoint(point, 1, &display, &found) != kCGErrorSuccess || !found) return true;
        CGRect bounds = CGDisplayBounds(display);
        if (!CGRectContainsPoint(bounds, point) || CGRectIsEmpty(bounds)) return true;
        out->displayId = display;
        out->width = (uint32_t)CGDisplayPixelsWide(display);
        out->height = (uint32_t)CGDisplayPixelsHigh(display);
        if (out->width && out->height) {
            out->x = MIN(out->width-1, (uint32_t)((point.x - bounds.origin.x) * out->width / bounds.size.width));
            out->y = MIN(out->height-1, (uint32_t)((point.y - bounds.origin.y) * out->height / bounds.size.height));
        }
        return true;
    }
}

static id attr(id element, CFStringRef key) {
    CFTypeRef value = NULL;
    if (!element || AXUIElementCopyAttributeValue((__bridge AXUIElementRef)element, key, &value) != kAXErrorSuccess)
        return nil;
    return CFBridgingRelease(value);
}

static bool owned(id element, pid_t pid) {
    pid_t found = 0;
    return element && CFGetTypeID((__bridge CFTypeRef)element) == AXUIElementGetTypeID()
        && AXUIElementGetPid((__bridge AXUIElementRef)element, &found) == kAXErrorSuccess && found == pid;
}

// The text areas in Skydive's windows: bounded, inside the verified process only. Its composer is a panel that never
// makes the app the active one, so neither the front app nor a focused window says anything about it.
static void collectTextAreas(id element, pid_t pid, int depth, int *visited, NSMutableArray *found) {
    if (depth > 9 || *visited > 400 || found.count > 1 || !owned(element, pid)) return;
    *visited += 1;
    NSString *role = attr(element, kAXRoleAttribute);
    if ([role isEqual:@"AXTextArea"]) { [found addObject:element]; return; }
    NSArray *children = attr(element, kAXChildrenAttribute);
    if (![children isKindOfClass:NSArray.class] || children.count > 64) return;
    for (id child in children) collectTextAreas(child, pid, depth + 1, visited, found);
}

static void addRoot(NSMutableArray *roots, id element, pid_t pid) {
    if (owned(element, pid) && roots.count < 32 && ![roots containsObject:element]) [roots addObject:element];
}

// Every window of Skydive that Accessibility gives away. An app that is not the active one may leave its floating
// panels out of its list of windows; those are asked for by where the window server draws them.
static NSArray *windowsOf(id app, pid_t pid) {
    NSMutableArray *roots = [NSMutableArray array];
    for (NSString *key in @[@"AXWindows", @"AXChildren"]) {
        NSArray *list = attr(app, (__bridge CFStringRef)key);
        if (![list isKindOfClass:NSArray.class]) continue;
        for (id e in list) if ([attr(e, kAXRoleAttribute) isEqual:@"AXWindow"]) addRoot(roots, e, pid);
    }
    addRoot(roots, attr(app, kAXFocusedWindowAttribute), pid);
    NSArray *shown = CFBridgingRelease(CGWindowListCopyWindowInfo(
        kCGWindowListOptionOnScreenOnly | kCGWindowListExcludeDesktopElements, kCGNullWindowID));
    for (NSDictionary *w in shown) {
        CGRect r;
        if ([w[(id)kCGWindowOwnerPID] intValue] != pid || [w[(id)kCGWindowLayer] intValue] <= 0) continue;
        if (!CGRectMakeWithDictionaryRepresentation((__bridge CFDictionaryRef)w[(id)kCGWindowBounds], &r)) continue;
        // The panel is mostly empty glass: a few points along its middle line reach what is drawn in it.
        for (int i = 1; i <= 5; i++) {
            AXUIElementRef hit = NULL;
            CGFloat x = CGRectGetMinX(r) + CGRectGetWidth(r) * (0.3 + 0.08 * i), y = CGRectGetMinY(r) + 58;
            if (AXUIElementCopyElementAtPosition((__bridge AXUIElementRef)app, x, y, &hit) != kAXErrorSuccess || !hit) continue;
            id element = CFBridgingRelease(hit);
            for (int up = 0; up < 12 && owned(element, pid); up++) {
                NSString *role = attr(element, kAXRoleAttribute);
                if ([role isEqual:@"AXWindow"]) { addRoot(roots, element, pid); break; }
                id parent = attr(element, kAXParentAttribute);
                if (!owned(parent, pid) || [attr(parent, kAXRoleAttribute) isEqual:@"AXApplication"]) {
                    addRoot(roots, element, pid);
                    break;
                }
                element = parent;
            }
        }
    }
    return roots;
}

// The composer: the one text area Skydive shows. With several of them nobody can say which one is meant.
static id composerIn(id app, pid_t pid, id __strong *host) {
    NSArray *windows = windowsOf(app, pid);
    NSMutableArray *found = [NSMutableArray array];
    int visited = 0;
    for (id window in windows) {
        NSMutableArray *here = [NSMutableArray array];
        collectTextAreas(window, pid, 0, &visited, here);
        for (id area in here) {
            if ([found containsObject:area]) continue;
            [found addObject:area];
            if (host) *host = window;
        }
    }
    id enabled = attr(found.firstObject, kAXEnabledAttribute);
    bool usable = found.count == 1 && (!enabled || [enabled boolValue]);
    if (!usable)
        os_log(OS_LOG_DEFAULT, "skydive composer not usable: windows=%d areas=%d elements=%d enabled=%d",
               (int)windows.count, (int)found.count, visited, enabled ? [enabled boolValue] : -1);
    return usable ? found.firstObject : nil;
}

static id composer(id app, pid_t pid) { return composerIn(app, pid, NULL); }

static NSInteger lengthOf(id field) {
    NSNumber *count = attr(field, kAXNumberOfCharactersAttribute);
    return [count isKindOfClass:NSNumber.class] ? count.integerValue : -1;
}

// Whether the keyboard goes to Skydive. Its composer is a panel: once somebody clicks another window it stays on
// screen, but takes neither text nor keys, although Accessibility goes on naming its text area as focused.
static bool holdsKeys(pid_t pid) {
    id system = CFBridgingRelease(AXUIElementCreateSystemWide());
    if (!system) return false;
    AXUIElementSetMessagingTimeout((__bridge AXUIElementRef)system, 0.2);
    return owned(attr(system, kAXFocusedUIElementAttribute), pid) || owned(attr(system, kAXFocusedApplicationAttribute), pid);
}

// Somebody is typing at the Mac right now: their words must not end up in Skydive.
static bool typing(void) {
    return CGEventSourceSecondsSinceLastEventType(kCGEventSourceStateHIDSystemState, kCGEventKeyDown) < 3;
}

// Gives the composer the keyboard for the moment of sending; true when it holds it.
static bool takeKeys(id app, id window, id field, pid_t pid) {
    AXUIElementSetAttributeValue((__bridge AXUIElementRef)app, kAXFrontmostAttribute, kCFBooleanTrue);
    if (owned(window, pid)) AXUIElementPerformAction((__bridge AXUIElementRef)window, kAXRaiseAction);
    for (int i = 0; i < 6; i++) {
        AXUIElementSetAttributeValue((__bridge AXUIElementRef)field, kAXFocusedAttribute, kCFBooleanTrue);
        usleep(60000);
        if (holdsKeys(pid)) return true;
    }
    return false;
}

// Puts `app` in front. The panel may hold the keyboard while that app counts as the front one already, so activating it
// alone changes nothing: the Hub steps in front for an instant and passes the turn on. It has no window to show.
static void bringFront(NSRunningApplication *app) {
    dispatch_async(dispatch_get_main_queue(), ^{
        [NSApp activateIgnoringOtherApps:YES];
        dispatch_after(dispatch_time(DISPATCH_TIME_NOW, 40 * NSEC_PER_MSEC), dispatch_get_main_queue(), ^{
            if (@available(macOS 14.0, *)) [NSApp yieldActivationToApplication:app];
            [app activateWithOptions:0];
        });
    });
}

// Bringing Skydive up puts ChatGPT in front, sometimes a moment later. Any other app is one the user turned to.
static bool hostInFront(NSRunningApplication *before) {
    NSRunningApplication *front = NSWorkspace.sharedWorkspace.frontmostApplication;
    return front.processIdentifier != before.processIdentifier && [front.bundleURL.path isEqual:host];
}

static const char *handBack(const char *result, NSRunningApplication *before, pid_t pid) {
    if (!before || before.terminated) return result;
    if (holdsKeys(pid) || hostInFront(before)) {
        bringFront(before);
        for (int i = 0; i < 8 && holdsKeys(pid); i++) usleep(50000);
        if (holdsKeys(pid)) os_log(OS_LOG_DEFAULT, "skydive still holds the keyboard after sending");
    }
    dispatch_after(dispatch_time(DISPATCH_TIME_NOW, 900 * NSEC_PER_MSEC), dispatch_get_main_queue(), ^{
        if (!before.terminated && hostInFront(before)) bringFront(before);
    });
    return result;
}

// The placeholder is drawn over the text area while Skydive thinks it is empty.
static bool placeholderOver(id element, pid_t pid, CGRect field, int depth, int *visited) {
    if (depth > 9 || *visited > 400 || !owned(element, pid)) return false;
    *visited += 1;
    NSString *role = attr(element, kAXRoleAttribute);
    if ([role isEqual:@"AXStaticText"]) {
        CGRect at;
        return frameOf(element, &at) && CGRectContainsPoint(CGRectInset(field, -4, -4), CGPointMake(CGRectGetMinX(at) + 2, CGRectGetMidY(at)));
    }
    if ([role isEqual:@"AXTextArea"]) return false;
    NSArray *children = attr(element, kAXChildrenAttribute);
    if (![children isKindOfClass:NSArray.class] || children.count > 64) return false;
    for (id child in children) if (placeholderOver(child, pid, field, depth + 1, visited)) return true;
    return false;
}

// Whether Skydive took notice of the text in its field. After a stop its panel refuses the keyboard until it is
// brought up again, and what is written then is neither shown nor sent.
static bool noticed(id window, id field, pid_t pid) {
    for (int i = 0; i < 4; i++) {
        usleep(50000);
        CGRect at;
        int visited = 0;
        if (frameOf(field, &at) && !placeholderOver(window, pid, at, 0, &visited)) return true;
    }
    return false;
}

static AXError writeField(id field, NSString *message) {
    AXUIElementRef element = (__bridge AXUIElementRef)field;
    AXUIElementSetAttributeValue(element, kAXFocusedAttribute, kCFBooleanTrue);
    // Written as typing would, so that the composer notices; as a whole value where that is not offered.
    AXError error = AXUIElementSetAttributeValue(element, kAXSelectedTextAttribute, (__bridge CFStringRef)message);
    if (error != kAXErrorSuccess && error != kAXErrorCannotComplete)
        error = AXUIElementSetAttributeValue(element, kAXValueAttribute, (__bridge CFStringRef)message);
    return error;
}

// Skydive's own Session > Hide Composer. After a stop the composer stays on screen but takes no input at all, not
// even a click, until it has been put away and brought up again.
static bool hideComposer(id app, pid_t pid) {
    id bar = attr(app, kAXMenuBarAttribute);
    if (!owned(bar, pid)) return false;
    for (id item in (NSArray *)attr(bar, kAXChildrenAttribute)) {
        for (id menu in (NSArray *)attr(item, kAXChildrenAttribute)) {
            for (id entry in (NSArray *)attr(menu, kAXChildrenAttribute)) {
                if (!owned(entry, pid) || ![attr(entry, kAXTitleAttribute) isEqual:@"Hide Composer"]) continue;
                return AXUIElementPerformAction((__bridge AXUIElementRef)entry, kAXPressAction) == kAXErrorSuccess;
            }
        }
    }
    return false;
}

// ChatGPT's own way to bring Skydive up. Opened directly, the app inside ChatGPT quits at once because nobody hands
// it a session.
static bool launch(void) {
    NSTask *task = [NSTask new];
    task.executableURL = [NSURL fileURLWithPath:@"/usr/bin/open"];
    task.arguments = @[@"-a", host, @"codex://skydive"];
    task.standardError = NSFileHandle.fileHandleWithNullDevice;
    if (![task launchAndReturnError:nil]) return false;
    [task waitUntilExit];
    return task.terminationStatus == 0;
}

// Brings the composer up and waits until it is there: it grows out of the screen's edge for up to two seconds.
static id bringUp(id app, pid_t pid, id __strong *window) {
    if (!launch()) return nil;
    for (int i = 0; i < 35; i++) {
        usleep(100000);
        id field = composerIn(app, pid, window);
        CGRect at;
        if (field && frameOf(field, &at) && at.size.height < 200) return field;
    }
    return nil;
}

// Takes back the Hub's own words, and nobody else's.
static void clearField(id field, NSString *message) {
    if ([attr(field, kAXValueAttribute) isEqual:message])
        AXUIElementSetAttributeValue((__bridge AXUIElementRef)field, kAXValueAttribute, CFSTR(""));
}

// The composer has no send button; Command-Return submits it. The keys go to Skydive's process alone, so nothing
// lands in the app somebody at the Mac is working in.
static void pressSubmit(pid_t pid) {
    CGEventSourceRef source = CGEventSourceCreate(kCGEventSourceStatePrivate);
    for (int down = 1; down >= 0; down--) {
        CGEventRef key = CGEventCreateKeyboardEvent(source, 36, down);
        if (!key) continue;
        CGEventSetFlags(key, kCGEventFlagMaskCommand);
        CGEventPostToPid(pid, key);
        CFRelease(key);
        usleep(20000);
    }
    if (source) CFRelease(source);
}

// What Skydive shows around its composer: a usage limit, a question, an error, each with its buttons. The composer's
// own row (placeholder, microphone, stop, close) is told apart by where it is, not by words, which depend on the language.
static NSString *wordsOf(id element, bool button) {
    for (NSString *key in button ? @[@"AXTitle", @"AXDescription", @"AXHelp"] : @[@"AXValue", @"AXTitle", @"AXDescription"]) {
        NSString *s = attr(element, (__bridge CFStringRef)key);
        if (![s isKindOfClass:NSString.class]) continue;
        s = [s stringByTrimmingCharactersInSet:NSCharacterSet.whitespaceAndNewlineCharacterSet];
        if (s.length) return s.length > 240 ? [s substringToIndex:240] : s;
    }
    return nil;
}

static bool isStop(NSString *label) {
    if (![label isKindOfClass:NSString.class]) return false;
    NSString *s = label.lowercaseString;
    return [s hasPrefix:@"stop skydive"] || [s hasPrefix:@"停止 skydive"] || [s hasPrefix:@"停止skydive"];
}

static void collectNotice(id element, pid_t pid, CGRect row, int depth, int *visited, NSMutableArray *texts,
                          NSMutableArray *buttons, NSMutableArray *stops) {
    if (depth > 9 || *visited > 400 || !owned(element, pid)) return;
    *visited += 1;
    NSString *role = attr(element, kAXRoleAttribute);
    bool button = [role isEqual:@"AXButton"], text = [role isEqual:@"AXStaticText"];
    if (button || text) {
        CGRect at;
        NSString *words = wordsOf(element, button);
        if (!words || !frameOf(element, &at)) return;
        // Its label may be only one of several it carries.
        if (button && (isStop(words) || isStop(attr(element, kAXDescriptionAttribute)) || isStop(attr(element, kAXHelpAttribute)))) {
            // At rest it stays in the tree, shrunk to a few points: there is nothing to stop then.
            if (CGRectGetWidth(at) >= 16) [stops addObject:element];
            return;
        }
        CGFloat middle = CGRectGetMidY(at);
        if (middle >= CGRectGetMinY(row) - 14 && middle <= CGRectGetMaxY(row) + 14) return;
        if (button && buttons.count < 6 && [attr(element, kAXEnabledAttribute) boolValue]) [buttons addObject:@[words, element]];
        if (text && texts.count < 6) [texts addObject:words];
        return;
    }
    if ([role isEqual:@"AXTextArea"]) return;
    NSArray *children = attr(element, kAXChildrenAttribute);
    if (![children isKindOfClass:NSArray.class] || children.count > 64) return;
    for (id child in children) collectNotice(child, pid, row, depth + 1, visited, texts, buttons, stops);
}

static bool readNotice(pid_t pid, NSMutableArray *texts, NSMutableArray *buttons, NSMutableArray *stops) {
    id app = CFBridgingRelease(AXUIElementCreateApplication(pid));
    if (!app) return false;
    AXUIElementSetMessagingTimeout((__bridge AXUIElementRef)app, 0.35);
    id window = nil, field = composerIn(app, pid, &window);
    CGRect row;
    if (!field || !frameOf(field, &row)) return false;
    // Only the window the composer is in: settings and other windows are not a message to the user.
    int visited = 0;
    if (!owned(window, pid)) return false;
    collectNotice(window, pid, row, 0, &visited, texts, buttons, stops);
    return true;
}

/// {"text":…,"buttons":[…],"canStop":…} as UTF-8 in `out`, or false when there is nothing to read.
bool rd_sky_notice(char *out, size_t size) {
    @autoreleasepool {
        pid_t pid = 0;
        if (!unlocked() || !trusted() || !(pid = rd_sky_available())) return false;
        NSMutableArray *texts = [NSMutableArray array], *buttons = [NSMutableArray array], *stops = [NSMutableArray array];
        if (!readNotice(pid, texts, buttons, stops)) return false;
        NSMutableArray *labels = [NSMutableArray array];
        for (NSArray *b in buttons) [labels addObject:b[0]];
        // @(a == b) boxes an int and goes out as 1, which a device does not take for true.
        NSData *json = [NSJSONSerialization dataWithJSONObject:@{@"text": [texts componentsJoinedByString:@"\n"],
            @"buttons": labels, @"canStop": stops.count == 1 ? @YES : @NO} options:0 error:nil];
        if (!json || json.length + 1 > size) return false;
        memcpy(out, json.bytes, json.length);
        out[json.length] = 0;
        return true;
    }
}

// Numbers count down while a message stays the same one.
static NSString *withoutDigits(NSString *s) {
    return [[s componentsSeparatedByCharactersInSet:NSCharacterSet.decimalDigitCharacterSet] componentsJoinedByString:@""];
}

typedef bool (*CheckLease)(const void *);
const char *rd_sky_command(const uint8_t *text, size_t len, CheckLease check, const void *ctx) {
    @autoreleasepool {
        if (!unlocked()) return "LOCKED";
        if (!text) {
            if (!signedSkydive(0)) return "NOT_INSTALLED";
            if (!check(ctx) || !unlocked()) return "FORBIDDEN";
            if (!launch()) return "OPEN_FAILED";
            // Accepted is not shown: say it is open only once it runs.
            for (int i = 0; i < 35; i++) {
                if (rd_sky_available()) return "OPENED";
                usleep(100000);
            }
            return "NOT_RUNNING";
        }
        if (!trusted()) return "AX_REQUIRED";
        pid_t pid = rd_sky_available();
        if (!pid) return "NOT_RUNNING";
        NSString *message = [[NSString alloc] initWithBytes:text length:len encoding:NSUTF8StringEncoding];
        if (!message.length) return "BAD_REQUEST";
        id app = CFBridgingRelease(AXUIElementCreateApplication(pid));
        if (!app) return "FOCUS_REQUIRED";
        AXUIElementSetMessagingTimeout((__bridge AXUIElementRef)app, 0.35);
        NSRunningApplication *before = nil;
        id window = nil, field = composerIn(app, pid, &window);
        if (!field) {
            // Put away on the Mac: bring the composer back, as the button on the phone does.
            if (!check(ctx)) return "FORBIDDEN";
            if (typing()) return "MAC_IN_USE";
            before = NSWorkspace.sharedWorkspace.frontmostApplication;
            field = bringUp(app, pid, &window);
        }
        if (!field || !owned(field, pid)) return handBack("FOCUS_REQUIRED", before, pid);
        for (int attempt = 0;; attempt++) {
            // Somebody's words are in it: they are neither overwritten nor sent.
            NSInteger present = lengthOf(field);
            if (present < 0) return handBack("FOCUS_REQUIRED", before, pid);
            if (present > 0) return handBack("DRAFT_EXISTS", before, pid);
            if (!check(ctx)) return handBack("FORBIDDEN", before, pid);
            // Also when Skydive holds the keyboard: it may just have been brought up under somebody's hands.
            if (typing()) return handBack("MAC_IN_USE", before, pid);
            if (!holdsKeys(pid)) {
                NSRunningApplication *front = NSWorkspace.sharedWorkspace.frontmostApplication;
                if (!before && front.processIdentifier != pid) before = front;
                takeKeys(app, window, field, pid);
            }
            AXError error = writeField(field, message);
            if (error == kAXErrorAPIDisabled) return handBack("AX_REQUIRED", before, pid);
            if (error == kAXErrorCannotComplete) return handBack("OUTCOME_UNKNOWN", before, pid);
            if (error != kAXErrorSuccess) return handBack("WRITE_FAILED", before, pid);
            if (noticed(window, field, pid)) break;
            clearField(field, message);
            os_log(OS_LOG_DEFAULT, "skydive did not notice the text, attempt %d", attempt);
            if (typing()) return handBack("MAC_IN_USE", before, pid);
            if (attempt > 0 || !check(ctx)) return handBack("FOCUS_REQUIRED", before, pid);
            NSRunningApplication *front = NSWorkspace.sharedWorkspace.frontmostApplication;
            if (!before && front.processIdentifier != pid) before = front;
            if (!hideComposer(app, pid)) return handBack("FOCUS_REQUIRED", before, pid);
            usleep(400000);
            field = bringUp(app, pid, &window);
            if (!field || !owned(field, pid)) return handBack("FOCUS_REQUIRED", before, pid);
        }
        if (![attr(field, kAXValueAttribute) isEqual:message]) return handBack("OUTCOME_UNKNOWN", before, pid);
        if (!check(ctx) || rd_sky_available() != pid) return handBack("FILLED", before, pid);
        pressSubmit(pid);
        // Sent is what empties the composer (or replaces it); anything else is left filled for the user to see.
        // A Skydive too busy to answer says nothing about it.
        AXError read = kAXErrorSuccess;
        for (int i = 0, away = 0; i < 12; i++) {
            usleep(100000);
            CFTypeRef count = NULL;
            read = AXUIElementCopyAttributeValue((__bridge AXUIElementRef)field, kAXNumberOfCharactersAttribute, &count);
            id left = CFBridgingRelease(count);
            if (read == kAXErrorInvalidUIElement) return handBack("SENT", before, pid);
            if (read == kAXErrorCannotComplete) { away = 0; continue; }
            if ([left isKindOfClass:NSNumber.class] && [left integerValue] == 0) return handBack("SENT", before, pid);
            away = composer(app, pid) ? 0 : away + 1;
            if (away == 3) return handBack("SENT", before, pid);
        }
        return handBack(read == kAXErrorCannotComplete ? "OUTCOME_UNKNOWN" : "FILLED", before, pid);
    }
}

/// Presses the button the user tapped on their device, if the message it belongs to is still the one shown.
/// A NULL label is Skydive's own stop.
const char *rd_sky_press(const char *label, const char *shown, CheckLease check, const void *ctx) {
    @autoreleasepool {
        if (!unlocked()) return "LOCKED";
        if (!trusted()) return "AX_REQUIRED";
        pid_t pid = rd_sky_available();
        if (!pid) return "NOT_RUNNING";
        NSMutableArray *texts = [NSMutableArray array], *buttons = [NSMutableArray array], *stops = [NSMutableArray array];
        if (!readNotice(pid, texts, buttons, stops)) return "CHANGED";
        id target = nil;
        if (!label) {
            if (stops.count == 1) target = stops.firstObject;
        } else {
            NSString *wanted = @(label), *before = shown ? @(shown) : nil;
            if (!wanted || !before) return "BAD_REQUEST";
            if (![withoutDigits(before) isEqual:withoutDigits([texts componentsJoinedByString:@"\n"])]) return "CHANGED";
            for (NSArray *b in buttons) {
                if (![b[0] isEqual:wanted]) continue;
                if (target) return "CHANGED";
                target = b[1];
            }
        }
        if (!target) return "CHANGED";
        if (!check(ctx) || !owned(target, pid)) return "FORBIDDEN";
        AXError error = AXUIElementPerformAction((__bridge AXUIElementRef)target, kAXPressAction);
        if (error == kAXErrorAPIDisabled) return "AX_REQUIRED";
        // The message may go away before it answers: the press was made.
        return error == kAXErrorSuccess || error == kAXErrorCannotComplete ? "PRESSED" : "CHANGED";
    }
}

// The I/O proc is attached to this *specific* AudioDeviceID. It cannot follow a
// system output change to speakers. HAL runs a single reader, Rust serializes writes.
enum { Capacity = 65536 };
typedef struct {
    AudioDeviceID device;
    AudioDeviceIOProcID proc;
    uint32_t sampleRate, phase;
    float previous;
    atomic_uint read, write;
    atomic_bool closing, failed;
    float fifo[Capacity];
} RDVoice;

static uint32_t streamRate(AudioDeviceID device) {
    AudioObjectPropertyAddress key = {kAudioDevicePropertyStreams, kAudioObjectPropertyScopeOutput, 0};
    AudioStreamID stream = 0;
    UInt32 size = sizeof(stream);
    if (AudioObjectGetPropertyData(device, &key, 0, NULL, &size, &stream) != noErr || !stream) return 0;
    key.mSelector = kAudioStreamPropertyVirtualFormat;
    key.mScope = kAudioObjectPropertyScopeGlobal;
    AudioStreamBasicDescription format = {0};
    size = sizeof(format);
    if (AudioObjectGetPropertyData(stream, &key, 0, NULL, &size, &format) != noErr
        || format.mFormatID != kAudioFormatLinearPCM
        || !(format.mFormatFlags & kAudioFormatFlagIsFloat)
        || (format.mFormatFlags & kAudioFormatFlagIsBigEndian)
        || format.mBitsPerChannel != 32 || format.mChannelsPerFrame != 2
        || !(format.mSampleRate >= 16000 && format.mSampleRate <= 192000)) return 0;
    return (uint32_t)format.mSampleRate;
}

static OSStatus render(AudioDeviceID device, const AudioTimeStamp *now, const AudioBufferList *input,
                       const AudioTimeStamp *inputTime, AudioBufferList *output,
                       const AudioTimeStamp *outputTime, void *context) {
    RDVoice *voice = context;
    if (!output) return noErr;
    for (uint32_t b = 0; b < output->mNumberBuffers; ++b) {
        AudioBuffer buffer = output->mBuffers[b];
        if (buffer.mData) memset(buffer.mData, 0, buffer.mDataByteSize);
    }
    if (atomic_load(&voice->closing)) return noErr;
    uint32_t n = output->mNumberBuffers;
    if (device != voice->device || (n != 1 && n != 2)) {
        atomic_store(&voice->failed, true);
        return noErr;
    }
    uint32_t channels = 2 / n;
    uint32_t frames = output->mBuffers[0].mDataByteSize / (channels * sizeof(float));
    for (uint32_t b = 0; b < n; ++b) {
        AudioBuffer buffer = output->mBuffers[b];
        if (!buffer.mData || buffer.mNumberChannels != channels ||
            buffer.mDataByteSize != frames * channels * sizeof(float)) {
            atomic_store(&voice->failed, true);
            return noErr;
        }
    }
    uint32_t read = atomic_load_explicit(&voice->read, memory_order_relaxed);
    uint32_t write = atomic_load_explicit(&voice->write, memory_order_acquire);
    frames = MIN(frames, write - read);
    for (uint32_t frame = 0; frame < frames; ++frame) {
        float x = voice->fifo[(read + frame) % Capacity];
        for (uint32_t b = 0; b < n; ++b) {
            float *out = output->mBuffers[b].mData;
            for (uint32_t c = 0; c < channels; ++c) out[frame * channels + c] = x;
        }
    }
    atomic_store_explicit(&voice->read, read + frames, memory_order_release);
    return noErr;
}

void rd_sky_audio_stop(void *context) {
    RDVoice *voice = context;
    atomic_store(&voice->closing, true);
    AudioDeviceStop(voice->device, voice->proc);
    // Never free callback memory while HAL might still reference it.
    OSStatus status = AudioDeviceDestroyIOProcID(voice->device, voice->proc);
    if (status == noErr || status == kAudioHardwareBadDeviceError) {
        memset_s(voice, sizeof(*voice), 0, sizeof(*voice));
        free(voice);
    }
}

void *rd_sky_audio_start(void) {
    AudioDeviceID device = blackHole();
    if (!device) return NULL;
    uint32_t rate = streamRate(device);
    if (!rate) return NULL;
    RDVoice *voice = calloc(1, sizeof(RDVoice));
    if (!voice) return NULL;
    voice->device = device;
    voice->sampleRate = rate;
    if (AudioDeviceCreateIOProcID(device, render, voice, &voice->proc) != noErr) {
        free(voice);
        return NULL;
    }
    if (blackHole() != device || AudioDeviceStart(device, voice->proc) != noErr) {
        rd_sky_audio_stop(voice);
        return NULL;
    }
    return voice;
}

// Resample mono S16LE into the HAL's actual rate, carrying fractional phase
// across chunks. Reject backlog instead of accumulating delayed instructions.
static bool enqueue(RDVoice *voice, const uint8_t *data, size_t len) {
    if (!data || !len || len > 8000 || len % 2) return false;
    uint32_t write = atomic_load_explicit(&voice->write, memory_order_relaxed);
    uint32_t read = atomic_load_explicit(&voice->read, memory_order_acquire);
    uint32_t rate = voice->sampleRate;
    uint32_t need = ((uint32_t)(len / 2) * rate + 15999) / 16000;
    if (write - read + need > MIN(Capacity, rate * 3 / 4)) return false;
    for (size_t i = 0; i < len; i += 2) {
        int16_t sample = (int16_t)(data[i] | ((uint16_t)data[i+1] << 8));
        float x = sample / 32768.0f;
        while (voice->phase < rate) {
            float fraction = (float)voice->phase / rate;
            voice->fifo[write++ % Capacity] = voice->previous + fraction * (x - voice->previous);
            voice->phase += 16000;
        }
        voice->phase -= rate;
        voice->previous = x;
    }
    atomic_store_explicit(&voice->write, write, memory_order_release);
    return true;
}

bool rd_sky_audio_write(void *context, const uint8_t *data, size_t len) {
    RDVoice *voice = context;
    if (atomic_load(&voice->failed) || atomic_load(&voice->closing)
        || blackHole() != voice->device || streamRate(voice->device) != voice->sampleRate) return false;
    return enqueue(voice, data, len);
}
