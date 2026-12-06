import 'dart:math';

import 'package:flash_share_app/gen/strings.g.dart';

String generateRandomAlias() {
  final random = Random();
  final adj = t.aliasGenerator.adjectives;
  final animals = t.aliasGenerator.animals;

  // The combination of both is locale dependent too.
  return t.aliasGenerator.combination(
    adjective: adj[random.nextInt(adj.length)],
    animal: animals[random.nextInt(animals.length)],
  );
}
