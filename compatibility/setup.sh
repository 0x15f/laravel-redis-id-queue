#!/usr/bin/env bash
# Resolve a moving compatibility lane in a disposable Horizon checkout.
# The separate locked lane pins the original Laravel 13.48 benchmark.
set -euo pipefail

checkout=${1:?Pass a clean Horizon v5.52.0 checkout and Laravel major (12 or 13)}
case "${2:-}" in
    12) framework='^12.78'; testbench='^10.9' ;;
    13) framework='^13.48'; testbench='^11.0' ;;
    *) echo 'Expected Laravel major 12 or 13.' >&2; exit 1 ;;
esac

cd "$checkout"
if [[ ! -f src/HorizonServiceProvider.php || ! -f testbench.yaml || -e vendor || -e composer.lock ]]; then
    echo 'Use a fresh, disposable checkout of laravel/horizon without vendor or composer.lock.' >&2
    exit 1
fi

composer require --dev --no-scripts --no-plugins --prefer-dist --no-interaction --no-progress \
    "laravel/framework:$framework" "orchestra/testbench:$testbench" "predis/predis:^3.8"
php vendor/bin/testbench package:discover
composer show laravel/framework | grep '^versions'
