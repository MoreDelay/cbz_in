//! Contains everything related to dealing with individual images.

use std::collections::{HashMap, VecDeque};
use std::ffi::OsStr;
use std::fs;
use std::io::BufRead as _;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::str::FromStr as _;

use exn::{ErrorExt as _, Exn, ResultExt as _};
use indicatif::ProgressBar;
use itertools::Itertools as _;
use signal_hook::consts::{SIGCHLD, SIGINT};
use signal_hook::iterator::Signals;
use tracing::{debug, trace, warn};

use crate::convert::ConversionConfig;
use crate::convert::search::ImageInfo;
use crate::error::{Interrupted, Msg};
use crate::spawn::{self, ManagedChild, Tool};
use crate::{CompactReport, ConversionTarget};

/// Represents the task to convert an image from one type to another.
#[derive(Debug)]
pub struct ConversionJob {
    /// The path to the image we want to convert.
    image_path: PathBuf,
    /// The conversion plan that remains to be executed for this image.
    plan: Plan,
}

impl ConversionJob {
    /// Create a new conversion job that will follow the plan.
    pub fn new(image_path: PathBuf, plan: Plan) -> Self {
        let cur = image_path
            .extension()
            .and_then(OsStr::to_str)
            .map(ImageFormat::from_str);
        assert_eq!(
            cur,
            Some(Ok(plan.format_from())),
            "conversion plan is inconsistent with provided image path"
        );
        Self { image_path, plan }
    }

    /// Get the conversion plan for this job.
    pub const fn plan(&self) -> &Plan {
        &self.plan
    }

    /// Convert this job to a running job.
    fn init(self, root: &Path) -> Result<RunConversionJob, Exn<Msg<RunConversionJob>>> {
        RunConversionJob::new(self, root)
    }
}

/// Represents the task to convert an image from one type to another.
#[derive(Debug)]
pub struct RunConversionJob {
    /// The current state of the job.
    state: State,
}

impl RunConversionJob {
    /// Create a running job for [`ConversionJob`].
    pub fn new(job: ConversionJob, root: &Path) -> Result<Self, Exn<Msg<Self>>> {
        let err = || Msg::new("Initialize conversion");

        let image_path = root.join(job.image_path);

        let sequence = job.plan.resolve(&image_path).or_raise(err)?;
        let waiting = StateWaiting {
            image_path,
            sequence,
            tool_use: ToolUse::Best,
        };
        let state = State::Waiting(waiting);
        Ok(Self { state })
    }

    /// Try to progress on this conversion job.
    ///
    /// As we need to wait for child processes to finish before advancing, we will not always
    /// succeed, which is encoded into the [`Proceeded`] return type.
    fn proceed(self) -> Result<Proceeded, Exn<Msg<Self>>> {
        let err = || Msg::new("Proceeding with a job");

        let proceeded = match self.state {
            State::Waiting(waiting) => {
                let state = State::Running(waiting.start_conversion().or_raise(err)?);
                Proceeded::Progress(Self { state })
            }
            State::Running(mut running) => {
                if running.child_done().or_raise(err)? {
                    let state = State::Completed(StateCompleted(running));
                    Proceeded::Progress(Self { state })
                } else {
                    let state = State::Running(running);
                    Proceeded::SameAsBefore(Self { state })
                }
            }
            State::Completed(completed) => match completed.complete() {
                Ok(Some(waiting)) => {
                    let state = State::Waiting(waiting);
                    Proceeded::Progress(Self { state })
                }
                Ok(None) => Proceeded::Finished,
                // we can recover from the error
                Err(Ok(waiting)) => {
                    let state = State::Waiting(waiting);
                    Proceeded::Progress(Self { state })
                }
                // we can not recover
                Err(Err(exn)) => {
                    return Err(exn.raise(err()));
                }
            },
        };
        Ok(proceeded)
    }
}

/// The return type for [`RunConversionJob::proceed`] to indicate if we made progress.
#[derive(Debug)]
enum Proceeded {
    /// The job could not make any progress.
    SameAsBefore(RunConversionJob),
    /// The job did make progress.
    Progress(RunConversionJob),
    /// The job finished.
    Finished,
}

/// A representation of the inner state machine of [`RunConversionJob`].
#[derive(Debug)]
enum State {
    /// We wait until a subprocess can be started.
    Waiting(StateWaiting),
    /// A child process is running for us.
    Running(StateRunning),
    /// Our child process has exited and we may clean up now.
    Completed(StateCompleted),
}

/// The data associated with the [`State::Waiting`].
#[derive(Debug)]
struct StateWaiting {
    /// The path to the image we want to convert.
    image_path: PathBuf,
    /// The conversion plan that remains to be executed for this image.
    sequence: Sequence,
    /// The type of tool we want to use for conversion.
    tool_use: ToolUse,
}

impl StateWaiting {
    /// State machine transition from [`State::Waiting`] to [`State::Running`].
    fn start_conversion(self) -> Result<StateRunning, Exn<Msg<Self>>> {
        use ConversionTarget as C;
        use ImageFormat as I;

        // let err = || Msg::new("Starting next conversion job");

        let Self {
            image_path,
            sequence,
            tool_use,
        } = self;
        let err = || {
            let path = image_path.display();
            Msg::new(format!("Converting image \"{path}\""))
        };

        debug!("start conversion for {image_path:?}: {sequence:?}");

        let (from, to) = sequence.next_step();
        let input = &image_path;
        let output = &image_path.with_extension(to.format().ext());

        let child = match tool_use {
            ToolUse::Best => match (from, to) {
                (I::Jpeg, C::Png) => spawn::convert_jpeg_to_png(input, output).or_raise(err)?,
                (I::Png, C::Jpeg) => spawn::convert_png_to_jpeg(input, output).or_raise(err)?,
                (I::Jpeg | I::Png, C::Avif) => spawn::encode_avif(input, output).or_raise(err)?,
                (I::Jpeg, C::Jxl { lossy }) => {
                    spawn::encode_jxl(input, output, lossy).or_raise(err)?
                }
                (I::Png, C::Jxl { .. }) => spawn::encode_jxl(input, output, true).or_raise(err)?,
                (I::Jpeg | I::Png, C::Webp) => spawn::encode_webp(input, output).or_raise(err)?,
                (I::Avif, C::Jpeg) => spawn::decode_avif_to_jpeg(input, output).or_raise(err)?,
                (I::Avif, C::Png) => spawn::decode_avif_to_png(input, output).or_raise(err)?,
                (I::Jxl, C::Jpeg) => spawn::decode_jxl_to_jpeg(input, output).or_raise(err)?,
                (I::Jxl, C::Png) => spawn::decode_jxl_to_png(input, output).or_raise(err)?,
                (I::Webp, C::Png) => spawn::decode_webp(input, output).or_raise(err)?,
                (_, _) => unreachable!(),
            },
            ToolUse::Backup { .. } => match spawn::convert_with_magick(input, output) {
                Ok(child) => child,
                Err(exn) => {
                    let last_exn = tool_use
                        .into_last_error()
                        .expect("checked by match that we can get exn");
                    let exn = Exn::raise_all(err(), [last_exn, exn]);
                    return Err(exn);
                }
            },
        };

        Ok(StateRunning {
            child,
            image_path,
            sequence,
            tool_use,
        })
    }
}

/// The data associated with the [`State::Running`].
#[derive(Debug)]
struct StateRunning {
    /// The tracked child process.
    child: ManagedChild,
    /// The original image path that is currently being converted.
    image_path: PathBuf,
    /// The conversion plan that remains to be executed for this image.
    sequence: Sequence,
    /// The type of tool we want to use for conversion.
    tool_use: ToolUse,
}

impl StateRunning {
    /// Check if the process has already completed.
    fn child_done(&mut self) -> Result<bool, Exn<Msg<Self>>> {
        let err = || {
            let path = self.image_path.display();
            Msg::new(format!(
                "Checking if a process finished working on \"{path}\"",
            ))
        };
        self.child.try_wait().or_raise(err)
    }
}

/// The data associated with the [`State::Completed`].
///
/// This is closer to a pseudo state between Running and Waiting. Its purpose is to perform the
/// final cleanup after the child process has completed the conversion.
#[derive(Debug)]
struct StateCompleted(StateRunning);

impl StateCompleted {
    /// State machine transition from [`State::Completed`] to [`State::Waiting`].
    ///
    /// Waits on the child process and deletes the original image file. If we completed all
    /// conversions as specified by the details, we stop here.
    ///
    /// On success, we either finished or we get the next task in the plan for this image.
    /// On error, we can either recover by converting with a backup plan, or we failed totally with
    /// a full error report on all error causes.
    fn complete(self) -> Result<Option<StateWaiting>, Result<StateWaiting, Exn<Msg<Self>>>> {
        let Self(StateRunning {
            child,
            image_path,
            sequence,
            tool_use,
        }) = self;

        debug!("completed conversion for {image_path:?}: {sequence:?}");

        if let Err(exn) = child.wait() {
            let err = Self::try_to_recover(exn, image_path, sequence, tool_use);
            return Err(err);
        }
        // at this point we have successfully converted the image and prepare the next conversion
        drop(tool_use);

        let err = || {
            let path = image_path.display();
            Msg::new(format!("Completing conversion for \"{path}\""))
        };

        fs::remove_file(&image_path).or_raise(err).map_err(Err)?;

        let after = match sequence {
            Sequence::OneStep { .. } | Sequence::Finish { .. } => None,
            Sequence::TwoStep { over, to, .. } => {
                let from = over.format();
                let waiting = StateWaiting {
                    image_path: image_path.with_extension(from.ext()),
                    sequence: Sequence::Finish { from, to },
                    tool_use: ToolUse::Best,
                };
                Some(waiting)
            }
        };
        Ok(after)
    }

    /// Fall back to an alternative conversion plan when the dedicated tool failed.
    ///
    /// When the child process exited abnormally, we can try to recover the conversion process
    /// using `magick`, as it is more forgiving for out-of-spec files than other tools.
    fn try_to_recover(
        exn: Exn<Msg<ManagedChild>>,
        image_path: PathBuf,
        sequence: Sequence,
        tool_use: ToolUse,
    ) -> Result<StateWaiting, Exn<Msg<Self>>> {
        let exn = match tool_use {
            ToolUse::Best => {
                let msg = Msg::new("Failed converting with intended tool");
                let exn = exn.raise(msg);
                let report = CompactReport::new(&exn);
                warn!("{report}");
                exn
            }
            ToolUse::Backup { last_error } => {
                let msg = Msg::new("Failed converting with backup tool");
                let exn = exn.raise(msg);

                let msg = format!("Give up trying to convert \"{}\"", image_path.display());
                let msg = Msg::new(msg);
                return Err(Exn::raise_all(msg, [last_error, exn]));
            }
        };

        let sequence = match sequence {
            Sequence::OneStep { from, to } | Sequence::TwoStep { from, to, .. } => {
                Sequence::TwoStep {
                    from,
                    over: ConversionTarget::Png,
                    to,
                }
            }
            // We trust that the dedicated tools produces spec-following image files
            Sequence::Finish { .. } => {
                let msg = "Image from a previous pass could not be formatted further, \
                                something is gravely wrong";
                return Err(exn.raise(Msg::new(msg)));
            }
        };

        let waiting = StateWaiting {
            image_path,
            sequence,
            tool_use: ToolUse::Backup { last_error: exn },
        };

        Ok(waiting)
    }
}

/// Represents the plan of the conversion sequence an image will go through.
#[derive(Debug, Clone, Copy)]
pub enum Plan {
    /// A single step conversion.
    OneStep {
        /// Initial image format.
        from: ImageFormat,
        /// Target image format.
        to: ConversionTarget,
    },
    /// The first step in a two-step conversion.
    TwoStep {
        /// Initial image format.
        from: ImageFormat,
        /// Intermediate image format.
        over: ConversionTarget,
        /// Target image format.
        to: ConversionTarget,
    },
    /// The concrete details of JXL conversion depend on whether the JXL file is a compressed JPEG
    /// file or not. This is only known when images have been prepared and can not be known
    /// beforehand.
    IndeterminateJxl {
        /// Initial image format.
        from: ImageFormat,
        /// Target image format.
        to: ConversionTarget,
    },
}

impl Plan {
    /// Determine the details for a specific image to reach the goal set out by the configuration.
    pub fn new(current: ImageFormat, config: ConversionConfig) -> Option<Self> {
        use ConversionTarget as C;
        use ImageFormat as I;

        let ConversionConfig { target, .. } = config;

        let out = match (current, target) {
            (a, b) if a == b.format() => return None,
            (I::Avif, C::Jxl { .. } | C::Webp) => Self::TwoStep {
                from: current,
                over: C::Png,
                to: target,
            },
            (I::Jxl, C::Avif | C::Webp) => Self::IndeterminateJxl {
                from: current,
                to: target,
            },
            (I::Webp, C::Jpeg | C::Avif | C::Jxl { .. }) => Self::TwoStep {
                from: current,
                over: C::Png,
                to: target,
            },
            (_, _) => Self::OneStep {
                from: current,
                to: target,
            },
        };
        Some(out)
    }

    /// Get the format from which to convert
    ///
    /// This is the format expected to be currently on disk.
    pub const fn format_from(self) -> ImageFormat {
        match self {
            Self::OneStep { from, .. } => from,
            Self::TwoStep { from, .. } => from,
            Self::IndeterminateJxl { from, .. } => from,
        }
    }

    /// Determine the tools that need to be installed for this conversion to work.
    pub fn required_tools(self) -> Vec<Tool> {
        use ConversionTarget as C;
        use ImageFormat as I;
        use Tool::*;

        const fn decode(from: ImageFormat) -> Tool {
            match from {
                I::Jpeg | I::Png => Magick,
                I::Avif => Avifdec,
                I::Jxl => Djxl,
                I::Webp => Dwebp,
            }
        }

        const fn encode(to: ImageFormat) -> Tool {
            match to {
                I::Jpeg | I::Png => Magick,
                I::Avif => Avifenc,
                I::Jxl => Cjxl,
                I::Webp => Cwebp,
            }
        }

        match self {
            Self::OneStep { from, to } => match (from, to) {
                (I::Jpeg | I::Png, _) => vec![encode(to.format())],
                (_, C::Jpeg | C::Png) => vec![decode(from)],
                (_, _) => unreachable!(),
            },
            Self::TwoStep { from, to, .. } => vec![decode(from), encode(to.format())],
            Self::IndeterminateJxl { to, .. } => vec![decode(I::Jxl), encode(to.format()), Jxlinfo],
        }
    }

    /// Resolve the conversion plan into a concrete sequence of conversion steps.
    fn resolve(self, image_path: &Path) -> Result<Sequence, Exn<Msg<Sequence>>> {
        Sequence::resolve(self, image_path)
    }
}

/// Represents the current sequence step that an image is going through.
#[derive(Debug, Clone, Copy)]
enum Sequence {
    /// A single step conversion.
    OneStep {
        /// Initial image format.
        from: ImageFormat,
        /// Target image format.
        to: ConversionTarget,
    },
    /// The first step in a two-step conversion.
    TwoStep {
        /// Initial image format.
        from: ImageFormat,
        /// Intermediate image format.
        over: ConversionTarget,
        /// Target image format.
        to: ConversionTarget,
    },
    /// The second step in a two-step conversion
    Finish {
        /// Current image format after intermediate step.
        from: ImageFormat,
        /// Target image format.
        to: ConversionTarget,
    },
}

impl Sequence {
    /// Resolve the conversion plan into a concrete sequence of conversion steps.
    fn resolve(details: Plan, image_path: &Path) -> Result<Self, Exn<Msg<Self>>> {
        let err = || {
            let path = image_path.display();
            Msg::new(format!("Resolving how to convert \"{path}\""))
        };

        match details {
            Plan::OneStep { from, to } => Ok(Self::OneStep { from, to }),
            Plan::TwoStep { from, over, to } => Ok(Self::TwoStep { from, over, to }),
            Plan::IndeterminateJxl { from, to } => {
                let over = if jxl_is_compressed_jpeg(image_path).or_raise(err)? {
                    debug!("jxl is compressed jpeg: {image_path:?}");
                    ConversionTarget::Jpeg
                } else {
                    debug!("jxl is encoded: {image_path:?}");
                    ConversionTarget::Png
                };
                Ok(Self::TwoStep { from, over, to })
            }
        }
    }

    /// Returns the conversion sequence that should be performed next in the current plan.
    const fn next_step(self) -> (ImageFormat, ConversionTarget) {
        match self {
            Self::OneStep { from, to } => (from, to),
            Self::TwoStep { from, over, .. } => (from, over),
            Self::Finish { from, to } => (from, to),
        }
    }
}

/// Check if a Jxl file is actually a re-encoded Jpeg.
///
/// If that is the case, then we would prefer to simply decode it again, instead of routing
/// over Png.
pub fn jxl_is_compressed_jpeg(image_path: &Path) -> Result<bool, Exn<Msg<()>>> {
    let err = || {
        let image_path = image_path.display();
        Msg::new(format!("Querying metadata of jxl file \"{image_path}\""))
    };

    let has_box: Result<_, std::io::Error> = spawn::run_jxlinfo(image_path)
        .and_then(ManagedChild::wait_with_output)
        .or_raise(err)?
        .stdout
        .lines()
        .try_fold(false, |mut acc, line| {
            acc |= line?.starts_with("box: type: \"jbrd\"");
            Ok(acc)
        });
    has_box.or_raise(err)
}

/// Indicates what tool to use for the next conversion.
///
/// While we prefer to use dedicated tools for all conversions, these tools may sometimes fail on
/// files that do not follow the image file specification fully. In that case, we fall back to try
/// with `magick`. Only if that also fails do we report an issue.
#[derive(Debug)]
enum ToolUse {
    /// Use the intended, dedicated tool.
    Best,
    /// We failed before, so try to use `magick` now.
    Backup {
        /// The error context from the last failure
        last_error: Exn<Msg<ManagedChild>>,
    },
}

impl ToolUse {
    /// Extract the error context from the previous failure.
    fn into_last_error(self) -> Option<Exn<Msg<ManagedChild>>> {
        match self {
            Self::Best => None,
            Self::Backup { last_error } => Some(last_error),
        }
    }
}

/// A collection of image conversion jobs.
///
/// This is the dedicated collection of jobs that only handles images. It is the task of other jobs
/// to prepare the image files in the filesystem such that all operations are non-destructive to
/// the original files.
pub struct ConversionJobs {
    /// A queue of jobs waiting to be run.
    job_queue: VecDeque<ConversionJob>,
    /// The number of jobs that run in parallel.
    n_workers: NonZeroUsize,
}

impl ConversionJobs {
    /// Initialize a new collection with the given jobs.
    pub fn new(
        images: Vec<ImageInfo>,
        config: ConversionConfig,
    ) -> Result<Option<Self>, Exn<Msg<Self>>> {
        // We need to make sure not to accidentally override an existing file. We also need to
        // prevent collisions when converting images of different types.
        let (job_queue, unchanged): (VecDeque<_>, VecDeque<_>) =
            images.into_iter().partition_map(|info| {
                let path = &info.path;
                if let Some(task) = Plan::new(info.format, config) {
                    trace!("create job for {path:?}: {task:?}");
                    either::Left(ConversionJob::new(info.path, task))
                } else {
                    trace!("skip conversion for {path:?}");
                    either::Right(info)
                }
            });

        if job_queue.is_empty() {
            return Ok(None);
        }
        let unchanged = unchanged
            .iter()
            .filter(|info| info.format == config.target.format())
            .fold(HashMap::new(), |mut map, info| {
                let name = info.path.with_extension("");
                map.entry(name).and_modify(|v| *v += 1).or_insert(1_usize);
                map
            });
        let mut name_occurrences = job_queue
            .iter()
            .map(|j| j.image_path.with_extension(""))
            .fold(HashMap::new(), |mut map, name| {
                map.entry(name).and_modify(|v| *v += 1).or_insert(1_usize);
                map
            });

        for (name, count) in unchanged {
            let entry = name_occurrences.entry(name).or_insert(0);
            *entry += count;
        }

        let collisions = name_occurrences
            .iter()
            .filter_map(|(path, count)| (*count > 1).then_some(path.to_str()?))
            .join(", ");
        if !collisions.is_empty() {
            let msg = format!("Conversion would create name collisions at: {collisions}");
            let exn = Exn::new(Msg::new(msg));
            return Err(exn);
        }

        Ok(Some(Self {
            job_queue,
            n_workers: config.n_workers,
        }))
    }

    /// Create an iterator over all image conversion jobs.
    pub fn iter(&self) -> impl Iterator<Item = &ConversionJob> {
        self.job_queue.iter()
    }

    /// The number of jobs stored.
    pub fn len(&self) -> usize {
        self.job_queue.len()
    }

    /// Run this job.
    pub fn run(self, root_dir: &Path, bar: Option<&ProgressBar>) -> Result<(), Exn<Msg<Self>>> {
        if let Some(bar) = bar {
            // no full reset to preserve ellapsed time (e.g. time spent extracting archive)
            bar.set_position(0);
            bar.set_length(self.len() as u64);
        }
        RunConversionJobs::new(self).run(root_dir, bar)
    }
}

/// Helper struct to execute [`ConversionJobs::run`].
struct RunConversionJobs {
    /// A queue of jobs waiting to be run.
    job_queue: VecDeque<ConversionJob>,
    /// Jobs we are currently actively progressing.
    jobs_in_progress: Vec<Option<RunConversionJob>>,
}

impl RunConversionJobs {
    /// Create the helper struct to actually run the conversion for these jobs.
    fn new(jobs: ConversionJobs) -> Self {
        let ConversionJobs {
            job_queue,
            n_workers,
        } = jobs;

        let range = 0..n_workers.get();
        let jobs_in_progress = range.map(|_| None).collect();
        Self {
            job_queue,
            jobs_in_progress,
        }
    }

    /// Run this job.
    fn run(
        mut self,
        root_dir: &Path,
        bar: Option<&ProgressBar>,
    ) -> Result<(), Exn<Msg<ConversionJobs>>> {
        let err = || Msg::new("Running conversion jobs");

        assert!(!self.job_queue.is_empty(), "queue filled by construction");

        // these signals will be catched from here on out until dropped
        let mut signals = Signals::new([SIGINT, SIGCHLD]).or_raise(err)?;

        // start out as many jobs as allowed
        for slot in &mut self.jobs_in_progress {
            let Some(job) = self.job_queue.pop_front() else {
                break;
            };
            *slot = Some(job.init(root_dir).or_raise(err)?);
        }
        self.proceed_jobs(root_dir, bar).or_raise(err)?;

        while self.jobs_pending() {
            for signal in signals.wait() {
                match signal {
                    SIGINT => {
                        let interrupted = Interrupted.raise();
                        return Err(interrupted.raise(err()));
                    }
                    SIGCHLD => self.proceed_jobs(root_dir, bar).or_raise(err)?,
                    _ => unreachable!(),
                }
            }
        }
        Ok(())
    }

    /// Try to proceed as many jobs as possible, until none are doing any more progress.
    fn proceed_jobs(
        &mut self,
        root_dir: &Path,
        bar: Option<&ProgressBar>,
    ) -> Result<(), Exn<Msg<Self>>> {
        let err = || Msg::new("Proceeding with as many jobs as currently possible");

        for slot in &mut self.jobs_in_progress {
            loop {
                match slot.take() {
                    Some(job) => match job.proceed().or_raise(err)? {
                        Proceeded::SameAsBefore(job) => {
                            *slot = Some(job);
                            break;
                        }
                        Proceeded::Progress(job) => *slot = Some(job),
                        Proceeded::Finished => {
                            if let Some(bar) = bar {
                                bar.inc(1);
                            }
                        }
                    },
                    None => match self.job_queue.pop_front() {
                        Some(job) => *slot = Some(job.init(root_dir).or_raise(err)?),
                        None => break,
                    },
                }
            }
        }
        Ok(())
    }

    /// Check if there are any jobs currently in progress.
    fn jobs_pending(&self) -> bool {
        self.jobs_in_progress.iter().any(Option::is_some)
    }
}

/// All supported image file formats.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ImageFormat {
    /// A JPEG file.
    Jpeg,
    /// A PNG file.
    Png,
    /// An AVIF file.
    Avif,
    /// A JXL file.
    Jxl,
    /// A WebP file.
    Webp,
}

impl ImageFormat {
    /// An array of all image formats.
    pub const ALL: &'static [Self] = &[Self::Jpeg, Self::Png, Self::Avif, Self::Jxl, Self::Webp];

    /// Get the file extension as string.
    #[must_use]
    pub const fn ext(self) -> &'static str {
        use ImageFormat::*;

        match self {
            Jpeg => "jpeg",
            Png => "png",
            Avif => "avif",
            Jxl => "jxl",
            Webp => "webp",
        }
    }
}

impl std::str::FromStr for ImageFormat {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        use ImageFormat::*;

        match s.to_lowercase().as_str() {
            "jpg" => Ok(Jpeg),
            "jpeg" => Ok(Jpeg),
            "png" => Ok(Png),
            "avif" => Ok(Avif),
            "jxl" => Ok(Jxl),
            "webp" => Ok(Webp),
            _ => Err("unsupported image format"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn check_jxlinfo_installed() {
        let out = Tool::Jxlinfo.available();
        assert!(
            matches!(out, Ok(true)),
            "WARNING: if this fails, ignore all other tests on jxls, install `jxlinfo` first"
        );
    }

    #[test]
    fn check_for_compressed_jxl() {
        let compressed_path = PathBuf::from("tests/data/compressed.jxl");
        assert!(compressed_path.exists());
        let out = jxl_is_compressed_jpeg(&compressed_path);
        assert!(matches!(out, Ok(true)));
    }

    #[test]
    fn check_for_encoded_jxl() {
        let encoded_path = PathBuf::from("tests/data/encoded.jxl");
        assert!(encoded_path.exists());
        let out = jxl_is_compressed_jpeg(&encoded_path);
        assert!(matches!(out, Ok(false)));
    }
}
