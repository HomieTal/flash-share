import 'package:flash_share_isolates/src/task/upload/pause_gate.dart';
import 'package:flutter_test/flutter_test.dart';

void main() {
  group('PauseGate', () {
    test('returns immediately when not paused', () async {
      final gate = PauseGate();

      await gate
          .waitWhilePaused(
            isCanceled: () => false,
            interval: const Duration(milliseconds: 5),
          )
          .timeout(const Duration(seconds: 1));
    });

    test('holds while paused until resumed', () async {
      final gate = PauseGate()..paused = true;
      var completed = false;

      final waiting = gate
          .waitWhilePaused(
            isCanceled: () => false,
            interval: const Duration(milliseconds: 5),
          )
          .then((_) => completed = true);

      await Future<void>.delayed(const Duration(milliseconds: 50));
      expect(completed, isFalse, reason: 'the gate must hold new work while paused');

      gate.paused = false;
      await waiting.timeout(const Duration(seconds: 1));
      expect(completed, isTrue, reason: 'the gate must release after resume');
    });

    test('returns early when canceled while paused', () async {
      final gate = PauseGate()..paused = true;
      var canceled = false;

      final waiting = gate.waitWhilePaused(
        isCanceled: () => canceled,
        interval: const Duration(milliseconds: 5),
      );

      await Future<void>.delayed(const Duration(milliseconds: 20));
      canceled = true;

      // Must return although still paused: a cancel is never blocked by a pause.
      await waiting.timeout(const Duration(seconds: 1));
      expect(gate.paused, isTrue, reason: 'cancel must not silently resume the gate');
    });

    test('stays closed after a pause/resume cycle', () async {
      final gate = PauseGate()..paused = true;
      gate.paused = false;

      await gate
          .waitWhilePaused(
            isCanceled: () => false,
            interval: const Duration(milliseconds: 5),
          )
          .timeout(const Duration(seconds: 1));
      expect(gate.paused, isFalse);
    });
  });
}
