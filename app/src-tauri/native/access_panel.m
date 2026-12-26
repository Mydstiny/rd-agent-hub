// The strip that sits beside System Settings while the user allows Accessibility. What there is to do depends on the
// system: up to macOS 26 the Hub's own icon is dragged from the strip into the list; 27.0 to 27.2 list the Hub with a
// switch; from 27.3 on the list takes neither: the app is added with the button under it, and an app it may control
// is chosen in an open panel, into which its icon can be dragged from the strip. The strip only reads
// where the Settings windows are; whether the permission is there it asks its caller.
#import <AppKit/AppKit.h>
#import <ApplicationServices/ApplicationServices.h>
#import <QuartzCore/QuartzCore.h>

static NSString *const kSettings = @"com.apple.systempreferences";
static const CGFloat kWidth = 468, kHeight = 112, kGap = 12, kIcon = 60;

typedef void (*RDAccessDone)(bool granted);
typedef bool (*RDAccessCheck)(void);
typedef NS_ENUM(int, RDMode) { RDModeDrag, RDModeSwitch, RDModeAdd };

/// How this system lets an app into the list.
int rd_access_mode(void) {
    NSOperatingSystemVersion v = NSProcessInfo.processInfo.operatingSystemVersion;
    if (v.majorVersion < 27) return RDModeDrag;
    return v.majorVersion == 27 && v.minorVersion < 3 ? RDModeSwitch : RDModeAdd;
}

typedef NS_ENUM(NSInteger, RDStep) { RDStepDrag, RDStepDragging, RDStepConfirm, RDStepDone };

@class RDAccessPanel;

@interface RDDragIcon : NSView <NSDraggingSource>
@property(nonatomic, weak) RDAccessPanel *owner;
@property(nonatomic) NSImage *image;
@property(nonatomic) NSPoint downAt;
@property(nonatomic) BOOL dragging;
@property(nonatomic) RDMode mode;
/// What the drag carries; without it the tile shows the buttons under the list.
@property(nonatomic) NSURL *file;
@property(nonatomic) CGFloat press;
@end

@interface RDAccessPanel : NSObject
@property(nonatomic) NSPanel *panel;
@property(nonatomic) NSWindow *ghost;
@property(nonatomic) CALayer *ghostIcon;
@property(nonatomic) CALayer *ghostHand;
@property(nonatomic) RDDragIcon *icon;
@property(nonatomic) NSTextField *title;
@property(nonatomic) NSTextField *hint;
@property(nonatomic) NSImageView *mark;
@property(nonatomic) NSArray<NSString *> *texts;
@property(nonatomic) NSTimer *timer;
@property(nonatomic) NSString *arrow;
@property(nonatomic) RDStep step;
@property(nonatomic) NSRect settings;
@property(nonatomic) NSTimeInterval asked, began, goneSince, stepSince;
@property(nonatomic) BOOL seen, shown;
@property(nonatomic) RDAccessDone done;
@property(nonatomic) RDAccessCheck check;
@property(nonatomic) RDMode mode;
/// Settings shows another window of its own: the user is choosing the app, or confirming.
@property(nonatomic) BOOL second;
@property(nonatomic) NSRect secondFrame, lastSecond;
/// The app to choose in the second step, if one is to be chosen.
@property(nonatomic) NSURL *target;
/// One app was allowed: macOS keeps that only for a while unless the user picks the lasting choice, so the last step says so.
@property(nonatomic, readonly) BOOL lasting;
- (void)moveTo:(RDStep)step;
@end

@implementation RDDragIcon
- (BOOL)acceptsFirstMouse:(NSEvent *)event { return YES; }
- (BOOL)mouseDownCanMoveWindow { return NO; }
- (void)resetCursorRects { if (self.file) [self addCursorRect:self.bounds cursor:NSCursor.openHandCursor]; }

- (void)drawRect:(NSRect)dirty {
    if (self.mode == RDModeAdd && !self.file) { [self drawAdd]; return; }
    NSRect slot = NSInsetRect(self.bounds, 1.5, 1.5);
    NSBezierPath *path = [NSBezierPath bezierPathWithRoundedRect:slot xRadius:18 yRadius:18];
    CGFloat dash[] = {5, 4};
    [path setLineDash:dash count:2 phase:0];
    path.lineWidth = 1.5;
    [[NSColor.labelColor colorWithAlphaComponent:self.dragging ? 0.35 : 0.18] setStroke];
    if (self.file) [path stroke];
    NSRect at = NSMakeRect((NSWidth(self.bounds) - kIcon) / 2, (NSHeight(self.bounds) - kIcon) / 2, kIcon, kIcon);
    [self.image drawInRect:at fromRect:NSZeroRect operation:NSCompositingOperationSourceOver
                  fraction:self.dragging ? 0.25 : 1 respectFlipped:YES hints:nil];
}

// The corner of the list with its two small buttons, the first one being pressed: what to look for in Settings.
- (void)drawAdd {
    CGFloat w = NSWidth(self.bounds), h = NSHeight(self.bounds);
    NSBezierPath *card = [NSBezierPath bezierPathWithRoundedRect:NSInsetRect(self.bounds, 1, 1) xRadius:18 yRadius:18];
    [[NSColor.labelColor colorWithAlphaComponent:0.07] setFill];
    [card fill];
    [[NSColor.labelColor colorWithAlphaComponent:0.16] setFill];
    for (int i = 0; i < 2; i++) {
        [[NSBezierPath bezierPathWithRoundedRect:NSMakeRect(13, h - 24 - i * 15, 9, 9) xRadius:3 yRadius:3] fill];
        [[NSBezierPath bezierPathWithRoundedRect:NSMakeRect(28, h - 21 - i * 15, i ? 24 : 36, 4) xRadius:2 yRadius:2] fill];
    }
    CGFloat r = 13 - 1.5 * self.press;
    NSPoint at = NSMakePoint(26, 24);
    [[NSColor colorWithSRGBRed:0 green:0.635 blue:0.969 alpha:1] setFill];
    [[NSBezierPath bezierPathWithOvalInRect:NSMakeRect(at.x - r, at.y - r, 2 * r, 2 * r)] fill];
    NSBezierPath *plus = [NSBezierPath bezierPath];
    CGFloat arm = r * 0.44;
    [plus moveToPoint:NSMakePoint(at.x - arm, at.y)]; [plus lineToPoint:NSMakePoint(at.x + arm, at.y)];
    [plus moveToPoint:NSMakePoint(at.x, at.y - arm)]; [plus lineToPoint:NSMakePoint(at.x, at.y + arm)];
    plus.lineWidth = 2.2; plus.lineCapStyle = NSLineCapStyleRound;
    [NSColor.whiteColor setStroke];
    [plus stroke];
    NSBezierPath *minus = [NSBezierPath bezierPath];
    [minus moveToPoint:NSMakePoint(w - 31, at.y)]; [minus lineToPoint:NSMakePoint(w - 21, at.y)];
    minus.lineWidth = 2.2; minus.lineCapStyle = NSLineCapStyleRound;
    [[NSColor.labelColor colorWithAlphaComponent:0.3] setStroke];
    [minus stroke];
}

- (void)mouseDown:(NSEvent *)event { self.downAt = event.locationInWindow; }

- (void)mouseDragged:(NSEvent *)event {
    if (self.dragging || !self.file) return;
    NSPoint p = event.locationInWindow;
    if (hypot(p.x - self.downAt.x, p.y - self.downAt.y) < 3) return;
    [self beginWith:event];
}

- (NSDraggingSession *)beginWith:(NSEvent *)event {
    // The app as a file, exactly what dragging it from Finder would carry.
    NSDraggingItem *item = [[NSDraggingItem alloc] initWithPasteboardWriter:self.file];
    NSRect at = NSMakeRect((NSWidth(self.bounds) - kIcon) / 2, (NSHeight(self.bounds) - kIcon) / 2, kIcon, kIcon);
    [item setDraggingFrame:at contents:self.image];
    NSDraggingSession *session = [self beginDraggingSessionWithItems:@[item] event:event source:self];
    session.animatesToStartingPositionsOnCancelOrFail = YES;
    return session;
}

- (NSDragOperation)draggingSession:(NSDraggingSession *)s sourceOperationMaskForDraggingContext:(NSDraggingContext)c {
    return NSDragOperationCopy | NSDragOperationLink | NSDragOperationGeneric;
}

- (void)draggingSession:(NSDraggingSession *)s willBeginAtPoint:(NSPoint)p {
    self.dragging = YES;
    self.needsDisplay = YES;
    if (self.mode == RDModeDrag) [self.owner moveTo:RDStepDragging];
}

- (void)draggingSession:(NSDraggingSession *)s endedAtPoint:(NSPoint)p operation:(NSDragOperation)operation {
    self.dragging = NO;
    self.needsDisplay = YES;
    if (self.mode == RDModeDrag) [self.owner moveTo:operation == NSDragOperationNone ? RDStepDrag : RDStepConfirm];
}
@end

static NSTextField *label(CGFloat size, NSFontWeight weight, NSColor *color, NSRect frame) {
    NSTextField *field = [NSTextField wrappingLabelWithString:@""];
    field.font = [NSFont systemFontOfSize:size weight:weight];
    field.textColor = color;
    field.selectable = NO;
    field.frame = frame;
    return field;
}

@implementation RDAccessPanel

- (instancetype)initWithTexts:(NSArray<NSString *> *)texts target:(NSURL *)target check:(RDAccessCheck)check done:(RDAccessDone)done {
    if (!(self = [super init])) return nil;
    _texts = texts;
    _done = done;
    _check = check;
    _mode = rd_access_mode();
    _target = target;
    _began = CACurrentMediaTime();

    NSRect frame = NSMakeRect(0, 0, kWidth, kHeight);
    _panel = [[NSPanel alloc] initWithContentRect:frame
                                        styleMask:NSWindowStyleMaskBorderless | NSWindowStyleMaskNonactivatingPanel
                                          backing:NSBackingStoreBuffered defer:NO];
    _panel.level = NSFloatingWindowLevel;
    _panel.releasedWhenClosed = NO;
    _panel.hidesOnDeactivate = NO;
    _panel.becomesKeyOnlyIfNeeded = YES;
    _panel.opaque = NO;
    _panel.backgroundColor = NSColor.clearColor;
    _panel.hasShadow = YES;
    _panel.alphaValue = 0;
    _panel.collectionBehavior = NSWindowCollectionBehaviorMoveToActiveSpace | NSWindowCollectionBehaviorIgnoresCycle;

    NSVisualEffectView *glass = [[NSVisualEffectView alloc] initWithFrame:frame];
    glass.material = NSVisualEffectMaterialPopover;
    glass.state = NSVisualEffectStateActive;
    glass.blendingMode = NSVisualEffectBlendingModeBehindWindow;
    glass.maskImage = [NSImage imageWithSize:NSMakeSize(49, 49) flipped:NO drawingHandler:^BOOL(NSRect r) {
        [NSColor.blackColor setFill];
        [[NSBezierPath bezierPathWithRoundedRect:r xRadius:24 yRadius:24] fill];
        return YES;
    }];
    glass.maskImage.capInsets = NSEdgeInsetsMake(24, 24, 24, 24);
    glass.maskImage.resizingMode = NSImageResizingModeStretch;
    _panel.contentView = glass;

    NSImage *art = [NSWorkspace.sharedWorkspace iconForFile:NSBundle.mainBundle.bundlePath];
    _icon = [[RDDragIcon alloc] initWithFrame:NSMakeRect(16, 16, 80, 80)];
    _icon.owner = self;
    _icon.mode = _mode;
    if (_mode == RDModeDrag) _icon.file = NSBundle.mainBundle.bundleURL;
    _icon.image = art;
    _icon.toolTip = texts[0];
    _icon.accessibilityElement = YES;
    _icon.accessibilityRole = NSAccessibilityImageRole;
    _icon.accessibilityLabel = @"RD Agent Hub";
    [glass addSubview:_icon];

    _mark = [[NSImageView alloc] initWithFrame:NSMakeRect(112, 57, 22, 22)];
    [glass addSubview:_mark];
    _title = label(15, NSFontWeightSemibold, NSColor.labelColor, NSMakeRect(140, 57, kWidth - 140 - 44, 22));
    _title.maximumNumberOfLines = 1;
    _title.lineBreakMode = NSLineBreakByTruncatingTail;
    _hint = label(12, NSFontWeightRegular, NSColor.secondaryLabelColor, NSMakeRect(112, 17, kWidth - 112 - 20, 34));
    [glass addSubview:_title];
    [glass addSubview:_hint];

    NSButton *close = [NSButton buttonWithImage:[NSImage imageWithSystemSymbolName:@"xmark" accessibilityDescription:texts[7]]
                                         target:self action:@selector(dismiss)];
    close.bordered = NO;
    close.contentTintColor = NSColor.secondaryLabelColor;
    close.frame = NSMakeRect(kWidth - 38, kHeight - 38, 26, 26);
    [glass addSubview:close];

    // The demonstration flies over the Settings window, so it has a window of its own that lets every click through.
    _ghost = [[NSWindow alloc] initWithContentRect:frame styleMask:NSWindowStyleMaskBorderless
                                           backing:NSBackingStoreBuffered defer:NO];
    _ghost.level = NSFloatingWindowLevel;
    _ghost.releasedWhenClosed = NO;
    _ghost.opaque = NO;
    _ghost.backgroundColor = NSColor.clearColor;
    _ghost.ignoresMouseEvents = YES;
    _ghost.hasShadow = NO;
    _ghost.collectionBehavior = _panel.collectionBehavior;
    _ghost.contentView.wantsLayer = YES;
    _ghostIcon = [CALayer layer];
    _ghostIcon.bounds = CGRectMake(0, 0, kIcon, kIcon);
    _ghostIcon.contents = art;
    _ghostIcon.opacity = 0;
    _ghostHand = [CALayer layer];
    NSImage *hand = NSCursor.closedHandCursor.image;
    _ghostHand.bounds = CGRectMake(0, 0, hand.size.width * 1.3, hand.size.height * 1.3);
    _ghostHand.position = CGPointMake(kIcon * 0.72, kIcon * 0.24);
    _ghostHand.contents = hand;
    [_ghostIcon addSublayer:_ghostHand];
    [_ghost.contentView.layer addSublayer:_ghostIcon];

    [self moveTo:RDStepDrag];
    __weak RDAccessPanel *weak = self;
    _timer = [NSTimer timerWithTimeInterval:1.0 / 30 repeats:YES block:^(NSTimer *t) { [weak tick]; }];
    [NSRunLoop.mainRunLoop addTimer:_timer forMode:NSRunLoopCommonModes];
    return self;
}

- (BOOL)lasting { return self.mode == RDModeAdd && self.target != nil; }

- (void)moveTo:(RDStep)step {
    if (self.step == RDStepDone) return;
    self.step = step;
    self.stepSince = CACurrentMediaTime();
    NSString *title = step == RDStepDrag ? self.texts[0] : step == RDStepDragging ? self.texts[2]
        : step == RDStepConfirm ? self.texts[3] : self.texts[5];
    NSString *hint = step == RDStepDrag ? self.texts[1] : step == RDStepDragging ? self.texts[1]
        : step == RDStepConfirm ? self.texts[4] : self.texts[6];
    self.title.stringValue = title;
    self.hint.stringValue = hint;
    [self showMark];
    if (self.mode == RDModeAdd) {
        self.icon.file = step == RDStepConfirm || step == RDStepDone ? self.target : nil;
        self.icon.image = [NSWorkspace.sharedWorkspace iconForFile:(self.icon.file ?: NSBundle.mainBundle.bundleURL).path];
        self.ghostIcon.contents = self.icon.image;
        self.icon.needsDisplay = YES;
        [self.icon.window invalidateCursorRectsForView:self.icon];
        // The windows of the second step are modal ones, above ordinary floating windows.
        NSWindowLevel level = step == RDStepConfirm ? NSModalPanelWindowLevel + 1 : NSFloatingWindowLevel;
        self.panel.level = level;
        self.ghost.level = level;
    }
    if (step == RDStepDrag || (step == RDStepConfirm && self.icon.file)) [self demonstrate]; else [self.ghostIcon removeAllAnimations];
    if (step != RDStepDragging)
        NSAccessibilityPostNotificationWithUserInfo(self.panel, NSAccessibilityAnnouncementRequestedNotification,
            @{NSAccessibilityAnnouncementKey: title, NSAccessibilityPriorityKey: @(NSAccessibilityPriorityMedium)});
}

- (void)showMark {
    NSString *symbol = self.step == RDStepDone ? (self.lasting ? @"3.circle.fill" : @"checkmark.circle.fill")
        : self.step == RDStepConfirm ? (self.mode == RDModeAdd ? @"2.circle.fill" : @"touchid")
        : self.mode == RDModeAdd ? @"1.circle.fill" : (self.arrow ?: @"arrow.up");
    NSImageSymbolConfiguration *size = [NSImageSymbolConfiguration configurationWithPointSize:16 weight:NSFontWeightSemibold];
    self.mark.image = [[NSImage imageWithSystemSymbolName:symbol accessibilityDescription:nil] imageWithSymbolConfiguration:size];
    self.mark.contentTintColor = [NSColor colorWithSRGBRed:0 green:0.635 blue:0.969 alpha:1];
}

// Where the front Settings window is, in AppKit's coordinates; an empty rectangle when it is not on this screen.
- (NSRect)findSettings:(BOOL *)running {
    NSArray<NSRunningApplication *> *apps = [NSRunningApplication runningApplicationsWithBundleIdentifier:kSettings];
    *running = apps.count > 0;
    if (!apps.count) return NSZeroRect;
    pid_t pid = apps.firstObject.processIdentifier;
    NSArray *windows = CFBridgingRelease(CGWindowListCopyWindowInfo(
        kCGWindowListOptionOnScreenOnly | kCGWindowListExcludeDesktopElements, kCGNullWindowID));
    CGRect best = CGRectZero, other = CGRectZero;
    for (NSDictionary *w in windows) {
        CGRect r;
        if ([w[(id)kCGWindowOwnerPID] intValue] != pid) continue;
        if (!CGRectMakeWithDictionaryRepresentation((__bridge CFDictionaryRef)w[(id)kCGWindowBounds], &r)) continue;
        if (r.size.width < 240 || r.size.height < 160) continue;
        // Front to back: a window over the main one is the sheet or panel in use.
        if (CGRectIsEmpty(other)) other = r;
        if ([w[(id)kCGWindowLayer] intValue] != 0) continue;
        if (r.size.width * r.size.height > best.size.width * best.size.height) best = r;
    }
    if (best.size.width < 300 || best.size.height < 200) return NSZeroRect;
    CGFloat top = NSMaxY(NSScreen.screens.firstObject.frame);
    self.second = !CGRectIsEmpty(other) && !CGRectEqualToRect(other, best);
    self.secondFrame = NSMakeRect(other.origin.x, top - CGRectGetMaxY(other), other.size.width, other.size.height);
    return NSMakeRect(best.origin.x, top - CGRectGetMaxY(best), best.size.width, best.size.height);
}

// The list fills the right part of Settings, beside its sidebar.
- (CGFloat)listCentre { return NSMinX(self.settings) + NSWidth(self.settings) * 0.655; }

- (void)place {
    NSScreen *screen = NSScreen.mainScreen;
    CGFloat most = 0;
    for (NSScreen *s in NSScreen.screens) {
        NSRect part = NSIntersectionRect(s.frame, self.settings);
        if (NSWidth(part) * NSHeight(part) > most) { most = NSWidth(part) * NSHeight(part); screen = s; }
    }
    NSRect room = NSInsetRect(screen.visibleFrame, 8, 8);
    CGFloat x = MIN(MAX([self listCentre] - kWidth / 2, NSMinX(room)), NSMaxX(room) - kWidth);
    CGFloat y = NSMinY(self.settings) - kGap - kHeight;
    self.arrow = @"arrow.up";
    if (y < NSMinY(room)) {
        // No room under the window: beside it, level with the list, and over its lower edge only as the last resort.
        CGFloat right = NSMaxX(self.settings) + kGap, left = NSMinX(self.settings) - kGap - kWidth;
        y = MAX(NSMinY(room), NSMidY(self.settings) - kHeight / 2);
        if (right + kWidth <= NSMaxX(room)) { x = right; self.arrow = @"arrow.left"; }
        else if (left >= NSMinX(room)) { x = left; self.arrow = @"arrow.right"; }
        else y = MAX(NSMinY(room), NSMinY(self.settings) + 16);
    }
    [self.panel setFrameOrigin:NSMakePoint(round(x), round(y))];
    [self coverGhost];
    [self showMark];
    if (self.step != RDStepDone) [self demonstrate];
}

- (void)coverGhost {
    NSRect all = NSUnionRect(self.settings, self.panel.frame);
    [self.ghost setFrame:self.second ? NSUnionRect(all, self.secondFrame) : all display:NO];
}

// The icon travels from the strip into the list and fades there, again and again, until the user takes it.
- (void)demonstrate {
    [self.ghostIcon removeAllAnimations];
    if (!self.icon.file) return;
    if (NSIsEmptyRect(self.settings) || NSWorkspace.sharedWorkspace.accessibilityDisplayShouldReduceMotion) return;
    NSPoint origin = self.ghost.frame.origin;
    NSRect slot = [self.panel convertRectToScreen:[self.icon convertRect:self.icon.bounds toView:nil]];
    CGPoint from = CGPointMake(NSMidX(slot) - origin.x, NSMidY(slot) - origin.y);
    NSRect over = self.mode == RDModeAdd ? self.secondFrame : self.settings;
    CGPoint to = CGPointMake((self.mode == RDModeAdd ? NSMidX(over) : [self listCentre]) - origin.x,
                             NSMinY(over) + NSHeight(over) * 0.56 - origin.y);
    CGMutablePathRef path = CGPathCreateMutable();
    CGPathMoveToPoint(path, NULL, from.x, from.y);
    // A slight bow, as a hand would carry it.
    CGPathAddQuadCurveToPoint(path, NULL, (from.x + to.x) / 2, MAX(from.y, to.y) + 26, to.x, to.y);
    CAKeyframeAnimation *move = [CAKeyframeAnimation animationWithKeyPath:@"position"];
    move.path = path;
    move.keyTimes = @[@0, @1];
    move.calculationMode = kCAAnimationPaced;
    CGPathRelease(path);
    move.beginTime = 0.5;
    move.duration = 1.15;
    move.fillMode = kCAFillModeBoth;
    move.timingFunction = [CAMediaTimingFunction functionWithControlPoints:0.45 :0.05 :0.2 :1];
    CAKeyframeAnimation *fade = [CAKeyframeAnimation animationWithKeyPath:@"opacity"];
    fade.values = @[@0, @0.92, @0.92, @0, @0];
    fade.keyTimes = @[@0, @0.14, @0.62, @0.76, @1];
    fade.duration = 3;
    CAKeyframeAnimation *size = [CAKeyframeAnimation animationWithKeyPath:@"transform.scale"];
    size.values = @[@1, @1.08, @1.08, @0.8, @0.8];
    size.keyTimes = fade.keyTimes;
    size.duration = 3;
    CAAnimationGroup *all = [CAAnimationGroup animation];
    all.animations = @[move, fade, size];
    all.duration = 3;
    all.repeatCount = HUGE_VALF;
    [self.ghostIcon addAnimation:all forKey:@"demo"];
}

- (void)setShown:(BOOL)shown {
    if (_shown == shown) return;
    _shown = shown;
    if (shown) { [self.ghost orderFrontRegardless]; [self.panel orderFrontRegardless]; }
    [NSAnimationContext runAnimationGroup:^(NSAnimationContext *c) {
        c.duration = shown ? 0.24 : 0.14;
        self.panel.animator.alphaValue = shown ? 1 : 0;
        self.ghost.animator.alphaValue = shown ? 1 : 0;
    } completionHandler:^{
        if (!self.shown) { [self.panel orderOut:nil]; [self.ghost orderOut:nil]; }
    }];
}

- (void)tick {
    NSTimeInterval now = CACurrentMediaTime();
    if (self.step != RDStepDone && now - self.asked > 0.5 && (self.asked = now) && self.check()) { [self moveTo:RDStepDone]; }
    if (self.step == RDStepDone && !self.lasting && now - self.stepSince > 1.8) { [self finish:YES]; return; }
    BOOL running = NO;
    NSRect found = [self findSettings:&running];
    if (NSIsEmptyRect(found)) {
        self.shown = NO;
        if (self.goneSince == 0) self.goneSince = now;
        // The lasting choice is made in Settings; leaving it ends that step. The permission itself is there already.
        if (self.step == RDStepDone && !running && now - self.goneSince > 1.5) { [self finish:YES]; return; }
        // Settings was closed, or never came up.
        if (self.step != RDStepDone && !running && now - self.goneSince > (self.seen ? 1.5 : 12)) [self finish:NO];
        return;
    }
    self.goneSince = 0;
    self.seen = YES;
    if (!NSEqualRects(found, self.settings)) { self.settings = found; [self place]; }
    if (self.mode == RDModeAdd && self.step != RDStepDone) {
        RDStep now2 = self.second ? RDStepConfirm : RDStepDrag;
        if (now2 != self.step || (self.second && !NSEqualRects(self.secondFrame, self.lastSecond))) {
            self.lastSecond = self.secondFrame;
            [self coverGhost];
            [self moveTo:now2];
        }
        if (!NSWorkspace.sharedWorkspace.accessibilityDisplayShouldReduceMotion) {
            double beat = fmod(now - self.began, 1.8);
            self.icon.press = beat < 0.5 ? sin(beat / 0.5 * M_PI) : 0;
            if (beat < 0.6) self.icon.needsDisplay = YES;
        }
    }
    // Never over another app the user turned to; while dragging, whatever is in front does not matter.
    BOOL front = [NSWorkspace.sharedWorkspace.frontmostApplication.bundleIdentifier isEqual:kSettings];
    self.shown = front || self.step == RDStepDragging || (self.step == RDStepDone && !self.lasting);
    // Dropped but nothing came of it (the question was cancelled): show again how it goes.
    if (self.mode == RDModeDrag && self.step == RDStepConfirm && front && now - self.stepSince > 20) [self moveTo:RDStepDrag];
    if (now - self.began > 900) [self finish:self.step == RDStepDone];
}

- (void)dismiss { [self finish:self.step == RDStepDone]; }

- (void)finish:(BOOL)granted {
    if (!self.timer) return;
    [self.timer invalidate];
    self.timer = nil;
    self.shown = NO;
    RDAccessDone done = self.done;
    self.done = NULL;
    if (done) done(granted);
}
@end

static RDAccessPanel *current;

// Where the app with this id is. A copy inside another app's bundle is the last choice: open panels treat those as files.
static NSURL *locate(NSString *identifier) {
    NSURL *running = [NSRunningApplication runningApplicationsWithBundleIdentifier:identifier].firstObject.bundleURL;
    if (running) return running;
    NSArray<NSURL *> *all = nil;
    if (@available(macOS 12.0, *)) all = [NSWorkspace.sharedWorkspace URLsForApplicationsWithBundleIdentifier:identifier];
    for (NSURL *url in all) if (![url.path containsString:@".app/"]) return url;
    return all.firstObject ?: [NSWorkspace.sharedWorkspace URLForApplicationWithBundleIdentifier:identifier];
}

/// `target` is the id of the app to choose, or NULL when every app is to be allowed.
/// Main thread only. Eight texts: title, hint, while dragging, second step, its hint, done, its hint, close.
void rd_access_panel_show(const char *const *texts, const char *target, RDAccessCheck check, RDAccessDone done) {
    NSMutableArray<NSString *> *words = [NSMutableArray array];
    for (int i = 0; i < 8; i++) [words addObject:@(texts[i])];
    [current finish:NO];
    current = [[RDAccessPanel alloc] initWithTexts:words target:target ? locate(@(target)) : nil check:check done:done];
}
