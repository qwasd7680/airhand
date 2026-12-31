use accesskit::{ActionHandler, ActionRequest, ActivationHandler, TreeUpdate};
use accesskit_macos::SubclassingAdapter;
use objc2::{class, msg_send, msg_send_id, rc::Id};
use objc2_app_kit::NSView;
use objc2_foundation::{MainThreadMarker, NSObject};
use std::ffi::c_void;

struct NoopActivation;
impl ActivationHandler for NoopActivation {
    fn request_initial_tree(&mut self) -> Option<TreeUpdate> {
        None
    }
}

struct NoopAction;
impl ActionHandler for NoopAction {
    fn do_action(&mut self, _request: ActionRequest) {}
}

fn main() {
    let mtm = MainThreadMarker::new().expect("kvo_drop must run on the main thread");
    let view = unsafe { NSView::new(mtm) };
    let view_ptr = Id::as_ptr(&view) as *mut c_void;
    let adapter = unsafe { SubclassingAdapter::new(view_ptr, NoopActivation, NoopAction) };
    let observer = NSObject::new();
    let key_path: Id<NSObject> = unsafe {
        msg_send_id![class!(NSString), stringWithUTF8String: c"nextResponder".as_ptr()]
    };
    unsafe {
        let _: () = msg_send![
            &*view,
            addObserver: &*observer,
            forKeyPath: &*key_path,
            options: 0usize,
            context: std::ptr::null_mut::<c_void>()
        ];
    }
    drop(adapter);
    unsafe {
        let _: () = msg_send![
            &*view,
            removeObserver: &*observer,
            forKeyPath: &*key_path,
            context: std::ptr::null_mut::<c_void>()
        ];
    }
    println!("kvo_drop: ok");
}
