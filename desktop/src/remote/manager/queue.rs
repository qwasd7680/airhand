//! Keep the exact destination with each submission. Navigating elsewhere
//! must never retarget a pending download or refresh the wrong folder.
use super::*;

#[derive(Default)]
pub(super) struct Queue {
    rows: Vec<Transfer>,
    scroll: UniformListScrollHandle,
}

#[derive(PartialEq, Eq)]
enum State {
    Queued,
    Running,
    Cancelling,
    Saved(u32),
    Cancelled,
    Failed(String),
}

impl State {
    fn pending(&self) -> bool {
        matches!(self, Self::Queued | Self::Running | Self::Cancelling)
    }
}

pub(super) struct Transfer {
    id: u64,
    name: String,
    count: usize,
    dest: Folder,
    state: State,
    done: u64,
    total: Option<u64>,
    sample: Option<(Instant, u64)>,
    rate: u64,
}

pub(super) fn size(bytes: u64) -> String {
    let (unit, label) = match bytes {
        0..1024 => return format!("{bytes} B"),
        1024..1_048_576 => (1024., "KiB"),
        1_048_576..1_073_741_824 => (1_048_576., "MiB"),
        _ => (1_073_741_824., "GiB"),
    };
    format!("{:.1} {label}", bytes as f64 / unit)
}

impl Transfer {
    pub(super) fn new(id: u64, name: String, count: usize, dest: Folder) -> Self {
        Self {
            id,
            name,
            count,
            dest,
            state: State::Queued,
            done: 0,
            total: None,
            sample: None,
            rate: 0,
        }
    }

    fn progress(&mut self, done: u64, total: Option<u64>, now: Instant) {
        let (at, bytes) = *self.sample.get_or_insert((now, 0));
        let elapsed = now.duration_since(at).as_secs_f64();
        if elapsed >= 0.5 {
            self.rate = (done.saturating_sub(bytes) as f64 / elapsed) as u64;
            self.sample = Some((now, done));
        }
        self.done = done;
        self.total = total;
    }

    fn status(&self) -> (String, Rgba) {
        match &self.state {
            State::Queued => (tr("排队中", "Queued").into(), shade(MUTED)),
            State::Running if self.done == 0 && self.total.is_none() => {
                (tr("正在准备…", "Preparing…").into(), shade(BLUE))
            }
            State::Running => {
                let mut text = size(self.done);
                if let Some(total) = self.total {
                    text.push_str(&format!(" / {}", size(total)));
                }
                if self.rate != 0 {
                    text.push_str(&format!(" · {}/s", size(self.rate)));
                    if let Some(total) = self.total.filter(|&n| n > self.done) {
                        let seconds = (total - self.done).div_ceil(self.rate);
                        text.push_str(&format!(
                            " · {} {}:{:02}",
                            tr("剩余", "Left"),
                            seconds / 60,
                            seconds % 60
                        ));
                    }
                }
                (text, shade(BLUE))
            }
            State::Cancelling => (tr("正在取消…", "Cancelling…").into(), shade(MUTED)),
            State::Saved(0) => (tr("已完成", "Complete").into(), color(0x087d5b, 0x6beacb)),
            State::Saved(n) => (
                format!("{} {n} {}", tr("已跳过", "Skipped"), tr("项", "items")),
                color(0x965300, 0xffc770),
            ),
            State::Cancelled => (tr("已取消", "Cancelled").into(), shade(MUTED)),
            State::Failed(error) => (error.clone(), color(0xb53642, 0xff9da6)),
        }
    }

    fn render(&self, cx: &Context<Manager>) -> Div {
        let id = self.id;
        let upload = self.dest.side() == Side::Remote;
        let (status, tint) = self.status();
        let name = if self.count > 1 {
            format!("{} {} · {}", self.count, tr("项", "items"), self.name)
        } else {
            self.name.clone()
        };
        let mut item = row()
            .w_full()
            .h(px(46.))
            .pl_3()
            .pr_4()
            .gap_3()
            .child(badge_icon(
                if upload { "upload" } else { "download" },
                shade(BLUE),
                28.,
            ))
            .child(
                column()
                    .min_w_0()
                    .flex_1()
                    .child(
                        div()
                            .truncate()
                            .text_size(px(13.))
                            .font_weight(FontWeight::MEDIUM)
                            .child(name),
                    )
                    .child(
                        note(format!(
                            "{}  {}",
                            if upload {
                                tr("上传到", "Upload to")
                            } else {
                                tr("下载到", "Download to")
                            },
                            self.dest.display()
                        ))
                        .truncate()
                        .text_size(px(11.)),
                    ),
            );
        let mut progress = column().min_w_0().flex_1().items_end().gap_1().child(
            div()
                .id(("status", id as usize))
                .text_color(tint)
                .text_size(px(12.))
                .truncate()
                .max_w_full()
                .child(status.clone())
                .tooltip(move |w, cx| {
                    gpui_kit::component::tooltip::Tooltip::new(status.clone()).build(w, cx)
                }),
        );
        if self.state == State::Running
            && let Some(total) = self.total.filter(|&n| n > 0)
        {
            let fraction = self.done.min(total) as f64 / total as f64;
            progress = progress.child(
                row()
                    .w_full()
                    .items_center()
                    .child(
                        div().flex_1().rounded_full().h(px(4.)).bg(wash()).child(
                            div()
                                .h_full()
                                .w(relative(fraction as f32))
                                .bg(accent())
                                .rounded_full(),
                        ),
                    )
                    .child(
                        note(format!("{}%", (fraction * 100.).floor() as u8)).text_size(px(11.)),
                    ),
            );
        }
        item = item.child(progress);
        let control = if self.state.pending() {
            let hint = tr("取消此任务", "Cancel this transfer");
            Button::new(("cancel-job", id as usize))
                .ghost()
                .small()
                .compact()
                .icon(icon("x", 15.))
                .accessibility_label(hint)
                .tooltip(hint)
                .disabled(self.state == State::Cancelling)
                .on_click(cx.listener(move |this, _, _, cx| {
                    if let Some(job) = this
                        .queue
                        .rows
                        .iter_mut()
                        .find(|job| job.id == id && job.state.pending())
                    {
                        job.state = State::Cancelling;
                        this.client.cancel(id);
                        cx.notify();
                    }
                }))
                .into_any_element()
        } else {
            let glyph = match self.state {
                State::Saved(0) => "circle-check",
                State::Cancelled => "circle-slash",
                _ => "circle-alert",
            };
            icon(glyph, 16.).text_color(tint).into_any_element()
        };
        item.child(row().w(px(26.)).justify_center().child(control))
    }
}

impl Queue {
    pub(super) fn busy(&self) -> bool {
        self.rows.iter().any(|job| job.state.pending())
    }

    pub(super) fn closed(&mut self, message: String) {
        for job in &mut self.rows {
            if job.state.pending() {
                job.state = State::Failed(message.clone());
            }
        }
    }

    pub(super) fn push(&mut self, job: Transfer) {
        self.rows.push(job);
        self.scroll
            .scroll_to_item(self.rows.len() - 1, ScrollStrategy::Bottom);
    }

    pub(super) fn update(&mut self, event: Event) -> Option<Folder> {
        let id = match &event {
            Event::Started { id }
            | Event::Finished { id, .. }
            | Event::Progress { id, .. }
            | Event::Cancelled { id }
            | Event::Failed { id, .. } => *id,
            Event::Listed { .. } => return None,
        };
        let job = self
            .rows
            .iter_mut()
            .find(|job| job.id == id && job.state.pending())?;
        match event {
            Event::Started { .. } if job.state != State::Cancelling => {
                job.state = State::Running;
                job.sample = Some((Instant::now(), 0));
            }
            Event::Progress { done, total, .. } => {
                job.progress(done, total, Instant::now());
            }
            Event::Finished { skipped, .. } => job.state = State::Saved(skipped),
            Event::Cancelled { .. } => job.state = State::Cancelled,
            Event::Failed { reason, .. } => job.state = State::Failed(reason),
            _ => {}
        }
        // Completed top-level items are retained even on failure or cancellation.
        (!job.state.pending() && job.sample.is_some()).then(|| job.dest.clone())
    }

    pub(super) fn view(&self, w: &Window, cx: &Context<Manager>) -> Div {
        let pending = self.rows.iter().filter(|t| t.state.pending()).count();
        let title = row()
            .h(px(38.))
            .px_3()
            .flex_none()
            .child(icon("list-checks", 16.).text_color(shade(BLUE)))
            .child(
                div()
                    .font_weight(FontWeight::SEMIBOLD)
                    .child(tr("传输队列", "Transfers")),
            )
            .when(pending > 0, |r| {
                r.child(note(format!("{pending} {}", tr("项待完成", "pending"))))
            })
            .child(div().flex_1())
            .when(self.rows.len() > pending, |r| {
                r.child(
                    Button::new("clear-transfers")
                        .small()
                        .ghost()
                        .label(tr("清除已结束任务", "Clear finished"))
                        .on_click(cx.listener(|this, _, _, cx| {
                            this.queue.rows.retain(|job| job.state.pending());
                            cx.notify();
                        })),
                )
            })
            .when(self.rows.is_empty(), |r| {
                r.child(note(tr(
                    "可将本机文件拖到右侧文件夹",
                    "Drop local files into a folder on the right",
                )))
            });
        let mut panel = panel_surface().overflow_hidden().child(title);
        if !self.rows.is_empty() {
            let limit = if w.viewport_size().height < px(640.) {
                2
            } else {
                3
            };
            let list = uniform_list(
                "transfer-list",
                self.rows.len(),
                cx.processor(|this, range: std::ops::Range<usize>, _, cx| {
                    range
                        .filter_map(|i| this.queue.rows.get(i).map(|item| item.render(cx)))
                        .collect::<Vec<_>>()
                }),
            )
            .size_full()
            .track_scroll(&self.scroll);
            panel = panel.child(
                div()
                    .relative()
                    .border_t_1()
                    .border_color(shade(LINE))
                    .h(px(46. * self.rows.len().min(limit) as f32 + 1.))
                    .child(list)
                    .child(Scrollbar::vertical(&self.scroll).id("transfer-scroll")),
            );
        }
        panel
    }
}

#[cfg(test)]
mod tests {
    use super::{Event, Folder, Queue, State, Transfer};
    use std::time::{Duration, Instant};

    #[test]
    fn late_events_cannot_retarget_or_revive_jobs() {
        let dest = Folder::Remote(vec!["Documents".into()]);
        let mut q = Queue::default();
        q.push(Transfer::new(1, "file.txt".into(), 1, dest.clone()));
        q.push(Transfer::new(
            2,
            "other.txt".into(),
            1,
            Folder::Remote(vec!["Downloads".into()]),
        ));
        q.update(Event::Started { id: 1 });
        q.rows[0].state = State::Cancelling;
        q.update(Event::Progress {
            id: 1,
            done: 10,
            total: Some(20),
        });
        assert!(q.rows[0].state == State::Cancelling);
        assert_eq!(q.update(Event::Cancelled { id: 1 }), Some(dest));
        assert_eq!(q.update(Event::Finished { id: 1, skipped: 0 }), None);
        assert!(q.rows[0].state == State::Cancelled);
        assert!(q.rows[1].state == State::Queued);
        q.closed("disconnected".into());
        assert!(q.rows[0].state == State::Cancelled);
        assert!(q.rows[1].state == State::Failed("disconnected".into()));
    }

    #[test]
    fn rates_allow_an_unknown_size_and_ignore_zero_time() {
        let mut job = Transfer::new(4, "资料".into(), 2, Folder::Remote(vec![]));
        let now = Instant::now();
        job.progress(0, None, now);
        job.progress(1024, None, now + Duration::from_millis(500));
        assert_eq!(job.rate, 2048);
        job.progress(2048, Some(2048), now + Duration::from_secs(1));
        assert_eq!(job.rate, 2048);
        assert_eq!(job.total, Some(2048));
    }
}
