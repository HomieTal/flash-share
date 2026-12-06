import 'package:flash_share_app/gen/strings.g.dart';
import 'package:flash_share_app/util/alias_generator.dart';
import 'package:flutter_test/flutter_test.dart';

void main() {
  test('generateRandomAlias combines an adjective with an animal', () {
    final animals = t.aliasGenerator.animals;
    final adjectives = t.aliasGenerator.adjectives;

    expect(animals, isNotEmpty);
    expect(animals.contains('Mango'), isFalse, reason: 'fruit list must be gone');
    expect(animals.contains('Dog'), isTrue);
    expect(animals.contains('Tiger'), isTrue);

    final samples = List.generate(50, (_) => generateRandomAlias());
    // ignore: avoid_print
    print('sample aliases: ${samples.take(10).join(", ")}');

    for (final alias in samples) {
      final parts = alias.split(' ');
      expect(parts.length, 2, reason: 'alias should be "<adjective> <animal>": $alias');
      expect(adjectives.contains(parts[0]), isTrue, reason: 'unknown adjective in $alias');
      expect(animals.contains(parts[1]), isTrue, reason: 'non-animal word in $alias');
    }
  });
}
