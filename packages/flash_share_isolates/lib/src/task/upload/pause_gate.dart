/// A gate that stalls an upload loop while a transfer session is paused.
///
/// Pause is a purely local, session-level concept: the file that is currently
/// in flight finishes gracefully, then no further file is started until the
/// gate is opened again. No protocol message is involved.
class PauseGate {
  /// Whether the loop should hold new work.
  bool paused = false;

  /// Waits until [paused] is false.
  ///
  /// Returns early when [isCanceled] reports true, so a cancel is never
  /// blocked behind a pause. Polling keeps the gate usable across isolates
  /// without requiring a wake-up channel.
  Future<void> waitWhilePaused({
    required bool Function() isCanceled,
    Duration interval = const Duration(milliseconds: 200),
  }) async {
    while (paused) {
      if (isCanceled()) {
        return;
      }
      await Future<void>.delayed(interval);
    }
  }
}
