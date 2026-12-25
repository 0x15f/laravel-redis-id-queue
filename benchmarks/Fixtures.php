<?php

declare(strict_types=1);

use Random\Engine\Xoshiro256StarStar;
use Random\Randomizer;

/**
 * Exact byte samples for a job's string property, not whole JSON documents.
 * Generate outside timed regions. The index seeds a private deterministic RNG.
 */
final class Fixtures
{
    public static function make(string $kind, int $bytes, int $index): string
    {
        if ($bytes < 0 || ! in_array($kind, ['catalog', 'mixed', 'opaque'], true)) {
            throw new InvalidArgumentException('Expected catalog, mixed or opaque and a nonnegative size.');
        }

        $rng = new Randomizer(new Xoshiro256StarStar($index));

        if ($kind === 'opaque') {
            return self::opaque($rng, $bytes);
        }

        if ($kind === 'catalog') {
            return self::catalog($rng, $bytes, $index);
        }

        // Alternate 128-byte slices. A partial final pair stays balanced.
        $length = intdiv($bytes + 1, 2);
        $catalog = self::catalog($rng, $length, $index);
        $opaque = self::opaque($rng, $bytes - $length);
        $data = '';

        for ($i = 0; $i < $length; $i += 128) {
            $data .= substr($catalog, $i, 128).substr($opaque, $i, 128);
        }

        return $data;
    }

    private static function opaque(Randomizer $rng, int $bytes): string
    {
        if ($bytes === 0) {
            return '';
        }

        return substr(base64_encode($rng->getBytes(intdiv(3 * $bytes + 3, 4))), 0, $bytes);
    }

    private static function catalog(Randomizer $rng, int $bytes, int $index): string
    {
        $colors = ['Indigo', 'Sand', 'Rose', 'Pine', 'Coral', 'Cloud', 'Slate', 'Olive'];
        $fabrics = ['Cotton', 'Denim', 'Linen', 'Silk', 'Wool', 'Twill', 'Canvas', 'Fleece'];
        $styles = ['Shirt', 'Trousers', 'Jacket', 'Pullover', 'Shorts', 'Coat', 'Dress', 'Skirt'];
        $sizes = ['XS', 'S', 'M', 'L', 'XL', 'XXL'];
        $data = '[';

        for ($row = 0; strlen($data) < $bytes; $row++) {
            $id = $rng->getInt(8000000000000, 8999999999999);
            $variant = $rng->getInt(40000000000000, 49999999999999);
            $color = $colors[$rng->getInt(0, 7)];
            $style = $styles[$rng->getInt(0, 7)];
            $size = $sizes[$rng->getInt(0, 5)];
            $title = $color.' '.$fabrics[$rng->getInt(0, 7)].' '.$style;
            $handle = strtolower(str_replace(' ', '-', $title));
            $data .= json_encode([
                'id' => 'gid://shopify/Product/'.$id,
                'title' => $title,
                'handle' => $handle.'-'.$id,
                'vendor' => 'Example Goods',
                'productType' => $style,
                'status' => 'ACTIVE',
                'featuredImage' => ['url' => "https://cdn.example.test/products/$handle.jpg?v=$id"],
                'variant' => [
                    'id' => 'gid://shopify/ProductVariant/'.$variant,
                    'sku' => "SKU-$index-$row-$size",
                    'price' => sprintf('%d.%02d', $rng->getInt(10, 300), $rng->getInt(0, 99)),
                    'inventoryQuantity' => $rng->getInt(0, 150),
                    'selectedOptions' => [
                        ['name' => 'Color', 'value' => $color],
                        ['name' => 'Size', 'value' => $size],
                    ],
                ],
            ], JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES).',';
        }

        return substr($data, 0, $bytes);
    }
}
