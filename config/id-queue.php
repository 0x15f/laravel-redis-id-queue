<?php

return [
    // false for stock Horizon, 'read' for dual readers, true for binary writes on horizon-id.
    'dashboard' => env('ID_QUEUE_DASHBOARD', false),
];
