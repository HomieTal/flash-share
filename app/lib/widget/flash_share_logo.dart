import 'package:flash_share_app/gen/assets.gen.dart';
import 'package:flutter/material.dart';

class FlashShareLogo extends StatelessWidget {
  final bool withText;

  /// Logical size of the logo image (width and height).
  final double size;

  const FlashShareLogo({
    required this.withText,
    this.size = 200,
    super.key,
  });

  @override
  Widget build(BuildContext context) {
    final logo = ColorFiltered(
      colorFilter: ColorFilter.mode(
        Theme.of(context).colorScheme.primary,
        BlendMode.srcATop,
      ),
      child: Assets.img.logo512.image(
        width: size,
        height: size,
      ),
    );

    if (withText) {
      return Column(
        children: [
          logo,
          Text(
            'Flash Share',
            style: Theme.of(context).textTheme.displaySmall,
            textAlign: TextAlign.center,
          ),
        ],
      );
    } else {
      return logo;
    }
  }
}
