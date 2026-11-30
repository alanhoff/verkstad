#!/usr/bin/env node
const { spawn, spawnSync } = require("node:child_process");
const { createInterface } = require("node:readline");

function run(executable, args, allowAlreadyEnabled = false) {
    const { status, signal, stdout, error } = spawnSync(executable, args, {
        encoding: "utf8",
        stdio: ["ignore", "pipe", "inherit"],
    });
    if (error) throw error;
    if (status === 0) return stdout;
    if (allowAlreadyEnabled && status === 1 && stdout.trim()) {
        const result = JSON.parse(stdout.trim().split("\n").at(-1));
        if (result.failureCode === "already_in_goal_state") return stdout;
    }
    process.stderr.write(stdout);
    throw new Error(`${args.slice(0, 2).join(" ")} failed (${signal ?? `exit ${status}`})`);
}

async function approveCodexHooks(executable, plugins) {
    const child = spawn(executable, [
        "--enable", "plugins", "--enable", "hooks", "--disable", "remote_plugin",
        "app-server", "--listen", "stdio://",
    ], { stdio: ["pipe", "pipe", "inherit"] });
    const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
    const closed = new Promise(resolve => child.once("close", resolve));
    let nextId = 0;
    const send = message => child.stdin.write(`${JSON.stringify(message)}\n`);

    async function request(method, params) {
        const id = ++nextId;
        send({ id, method, params });
        for (;;) {
            const { value, done } = await lines.next();
            if (done) throw new Error(`Codex app-server closed during ${method}`);
            const message = JSON.parse(value);
            if (message.id !== id) continue;
            if (message.error) throw new Error(`${method}: ${message.error.message}`);
            return message.result;
        }
    }

    try {
        await request("initialize", { clientInfo: { name: "verkstad", title: "Verkstad", version: "1" } });
        send({ method: "initialized" });
        const { data: [inventory] } = await request("hooks/list", { cwds: [process.cwd()] });
        const invalid = inventory.errors[0];
        if (invalid) throw new Error(`${invalid.path}: ${invalid.message}`);
        const failedHook = inventory.warnings.find(warning =>
            /^(failed to (read|parse) plugin hooks config|invalid matcher) /.test(warning)
            && plugins.some(({ installedPath }) => warning.includes(`${installedPath}/`)),
        );
        if (failedHook) throw new Error(failedHook);

        const approved = new Set(plugins.map(plugin => plugin.pluginId));
        const state = Object.fromEntries(inventory.hooks
            .filter(hook => hook.source === "plugin" && approved.has(hook.pluginId) && hook.enabled
                && ["untrusted", "modified"].includes(hook.trustStatus))
            .map(hook => [hook.key, { trusted_hash: hook.currentHash }]));
        if (Object.keys(state).length) {
            await request("config/batchWrite", {
                edits: [{ keyPath: "hooks.state", value: state, mergeStrategy: "upsert" }],
                reloadUserConfig: true,
            });
        }
    } finally {
        child.stdin.end();
        await closed;
    }
}

async function installPlugins(executable, provider, plugins) {
    process.env.GIT_TERMINAL_PROMPT = "0";
    const codex = provider === "codex";
    const scope = codex ? ["--enable", "plugins", "--disable", "remote_plugin"] : ["--scope", "user"];
    const marketplaces = new Set(plugins.map(plugin => plugin.marketplace).filter(Boolean));
    for (const source of marketplaces) {
        run(executable, ["plugin", "marketplace", "add", ...scope, "--", source]);
    }
    const approved = [];
    for (const plugin of plugins) {
        try {
            if (codex) {
                const result = run(executable, ["plugin", "add", ...scope, "--json", "--", plugin.id]);
                if (plugin.approve_hooks) approved.push(JSON.parse(result));
            } else {
                run(executable, ["plugin", "install", ...scope, "--", plugin.id]);
                run(executable, ["plugin", "enable", ...scope, "--json", "--", plugin.id], true);
            }
        } catch (error) {
            throw new Error(`plugin ${plugin.id}: ${error.message}`);
        }
    }
    if (approved.length) await approveCodexHooks(executable, approved);
}
