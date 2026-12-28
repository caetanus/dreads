<?php

declare(strict_types=1);

namespace Dreads\Client;

/**
 * The methods of phpredis that are about one key, each with a way to its shard. They have to be declared as
 * the version of the extension declares them, so they are made from that.
 */
final class Generator
{
    /** Those of another name than their command. */
    private const NAMES = ['sgetmembers' => 'SMEMBERS', 'lsize' => 'LLEN'];

    public static function code(): string
    {
        $all = '';
        foreach ((new \ReflectionClass(\Redis::class))->getMethods(\ReflectionMethod::IS_PUBLIC) as $m) {
            $name = self::NAMES[strtolower($m->name)] ?? strtoupper($m->name);
            $first = $m->getParameters()[0] ?? null;
            if (!isset(Commands::ONE_KEY[$name]) || $first?->getName() !== 'key' || $m->isStatic()) {
                continue;
            }
            $declared = $passed = [];
            $refs = false;
            foreach ($m->getParameters() as $p) {
                $refs = $refs || $p->isPassedByReference();
                $x = ($p->isPassedByReference() ? '&' : '') . ($p->isVariadic() ? '...' : '') . '$' . $p->getName();
                $default = $p->isDefaultValueAvailable() ? ' = ' . self::default($p) : '';
                $declared[] = self::type($p->getType()) . $x . $default;
                $passed[] = ltrim($x, '&');
            }
            // (with one argument or with two that say the same some of them answer in another way)
            $passed = $refs ? implode(', ', $passed) : '...\func_get_args()';
            $returned = $m->getReturnType() ?? $m->getTentativeReturnType();
            $returned = $returned ? ': ' . rtrim(self::type($returned)) : '';
            $all .= sprintf(
                "\n    public function %s(%s)%s\n    {\n        if ((\$c = \$this->dreadsOf(\$key)) === null) {\n"
                . "            return parent::%1\$s(%4\$s);\n        }\n        try {\n"
                . "            return \$c->%1\$s(%4\$s);\n        } finally {\n            \$this->dreadsAfter(\$c);\n        }\n    }\n",
                $m->name,
                implode(', ', $declared),
                $returned,
                $passed,
            );
        }
        return "namespace Dreads\\Client;\n\n/** @internal */\nabstract class OneKey extends \\Redis\n{\n"
            . "    abstract protected function dreadsOf(string \$key): ?\\Redis;\n\n"
            . "    abstract protected function dreadsAfter(\\Redis \$c): void;\n{$all}}\n";
    }

    /** What it was made from. */
    public static function version(): string
    {
        return phpversion('redis') ?: '';
    }

    private static function type(?\ReflectionType $t): string
    {
        return $t === null ? '' : preg_replace('/\b(Redis|RedisCluster)\b/', '\\\\$1', (string) $t) . ' ';
    }

    private static function default(\ReflectionParameter $p): string
    {
        if ($p->isDefaultValueConstant()) {
            return '\\' . ltrim((string) $p->getDefaultValueConstantName(), '\\');
        }
        return var_export($p->getDefaultValue(), true);
    }
}
