'use strict';

// WAB-1636: Verify the published tarball compiles in an isolated TypeScript
// consumer (catching missing hand-written .d.ts files like WAB-1384) and loads
// all named CommonJS runtime exports.

const { execFileSync } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const REPO_ROOT = path.resolve(__dirname, '..');
const EXPECTED_RUNTIME_EXPORTS = [
  'makeMongoDBStore',
  'cleanupMongoDBStore',
  'makeEnhancedMongoDBStore',
  'getConnectionManager',
  'getConnectionMetrics',
  'ConnectionManager',
  'normalizeMessageTimestamp',
  'shutdownSharedQueueManager',
];
const EXPECTED_PACKED_DECLARATIONS = [
  'dist/index.d.ts',
  'dist/types.d.ts',
  'dist/types-enhanced.d.ts',
  'dist/types/connection.d.ts',
];

function run(cmd, args, options = {}) {
  return execFileSync(cmd, args, {
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
    ...options,
  });
}

function checkPackageDeclarationsStrict(consumerDir, tsconfigPath, pkgName) {
  const ts = require(path.join(REPO_ROOT, 'node_modules', 'typescript'));
  const readResult = ts.readConfigFile(tsconfigPath, ts.sys.readFile);
  if (readResult.error) {
    throw new Error(ts.flattenDiagnosticMessageText(readResult.error.messageText, '\n'));
  }

  const parsed = ts.parseJsonConfigFileContent(
    readResult.config,
    ts.sys,
    consumerDir,
    { skipLibCheck: false },
    tsconfigPath,
  );
  if (parsed.errors.length > 0) {
    throw new Error(
      parsed.errors.map((d) => ts.flattenDiagnosticMessageText(d.messageText, '\n')).join('\n'),
    );
  }

  const program = ts.createProgram({
    rootNames: parsed.fileNames,
    options: parsed.options,
  });
  if (program.getCompilerOptions().skipLibCheck !== false) {
    throw new Error('Expected strict declaration check to compile with skipLibCheck === false.');
  }
  const realConsumerDir = fs.realpathSync(consumerDir);
  const realPkgDir = fs.realpathSync(path.join(consumerDir, 'node_modules', ...pkgName.split('/')));

  // Filter skipLibCheck=false diagnostics to consumer.ts, global errors, and our own
  // @fatomate/baileys-mongodb-store declarations (excluding third-party peer typings
  // such as upstream baileys/baileys-core which ship unresolved optional peer refs).
  const allDiagnostics = ts.getPreEmitDiagnostics(program);
  const ownedDiagnostics = allDiagnostics.filter((diag) => {
    if (!diag.file) return true;
    let filePath;
    try {
      filePath = fs.realpathSync(diag.file.fileName);
    } catch {
      filePath = path.resolve(diag.file.fileName);
    }
    const isConsumerFile = filePath.startsWith(realConsumerDir + path.sep) && !filePath.includes(`${path.sep}node_modules${path.sep}`);
    const isOwnedPkgFile =
      filePath.startsWith(realPkgDir + path.sep) &&
      !filePath.startsWith(path.join(realPkgDir, 'node_modules') + path.sep);
    return isConsumerFile || isOwnedPkgFile;
  });

  if (ownedDiagnostics.length > 0) {
    const host = {
      getCurrentDirectory: () => consumerDir,
      getCanonicalFileName: (fileName) => fileName,
      getNewLine: () => '\n',
    };
    throw new Error(
      'Strict declaration check failed for consumer or package declarations:\n' +
        ts.formatDiagnostics(ownedDiagnostics, host),
    );
  }

  // Verify TypeScript actually resolved our shipped declaration files into the program.
  const loadedFiles = new Set(
    program.getSourceFiles().map((sf) => {
      try {
        return fs.realpathSync(sf.fileName);
      } catch {
        return path.resolve(sf.fileName);
      }
    }),
  );
  for (const relPath of EXPECTED_PACKED_DECLARATIONS) {
    const absPath = path.join(realPkgDir, relPath);
    if (!loadedFiles.has(absPath)) {
      throw new Error(`Packed declaration was not loaded by TypeScript program: ${relPath}`);
    }
  }
  const ownedLoadedCount = [...loadedFiles].filter((f) => f.startsWith(realPkgDir + path.sep)).length;

  return {
    ownedChecked: ownedLoadedCount,
    thirdPartyIgnored: allDiagnostics.length - ownedDiagnostics.length,
  };
}

function main() {
  const pkg = JSON.parse(fs.readFileSync(path.join(REPO_ROOT, 'package.json'), 'utf8'));
  const distIndexJs = path.join(REPO_ROOT, 'dist', 'index.js');
  const distIndexDts = path.join(REPO_ROOT, 'dist', 'index.d.ts');
  const repoTsc = path.join(REPO_ROOT, 'node_modules', '.bin', process.platform === 'win32' ? 'tsc.cmd' : 'tsc');

  if (!fs.existsSync(distIndexJs) || !fs.existsSync(distIndexDts)) {
    throw new Error('dist/index.js and dist/index.d.ts must exist before verifying packed consumer (run npm run build first).');
  }
  if (!fs.existsSync(repoTsc)) {
    throw new Error(`Repo TypeScript compiler not found at ${repoTsc}`);
  }

  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'baileys-packed-consumer-'));
  const packDir = path.join(tmpRoot, 'pack');
  const consumerDir = path.join(tmpRoot, 'consumer');
  fs.mkdirSync(packDir, { recursive: true });
  fs.mkdirSync(consumerDir, { recursive: true });

  try {
    const packStdout = run(
      'npm',
      ['pack', '--json', '--loglevel=error', '--ignore-scripts', '--pack-destination', packDir],
      { cwd: REPO_ROOT },
    );
    const [packInfo] = JSON.parse(packStdout);
    if (!packInfo || packInfo.name !== pkg.name || packInfo.version !== pkg.version) {
      throw new Error(`Unexpected npm pack metadata: ${packStdout}`);
    }
    const packedPaths = new Set((packInfo.files || []).map((entry) => entry.path));
    for (const requiredPath of ['dist/index.js', 'dist/index.d.ts']) {
      if (!packedPaths.has(requiredPath)) {
        throw new Error(`Packed tarball missing required file: ${requiredPath}`);
      }
    }

    const tarballPath = path.join(packDir, packInfo.filename);
    fs.writeFileSync(
      path.join(consumerDir, 'package.json'),
      JSON.stringify(
        {
          name: 'baileys-packed-consumer-check',
          private: true,
          version: '0.0.0',
        },
        null,
        2,
      ) + '\n',
      'utf8',
    );

    const installArgs = ['install', '--ignore-scripts', '--no-audit', '--no-fund', tarballPath];
    if (pkg.devDependencies && pkg.devDependencies.baileys) {
      installArgs.push(`baileys@${pkg.devDependencies.baileys}`);
    }
    run('npm', installArgs, {
      cwd: consumerDir,
    });

    const consumerTs = [
      "import {",
      "  makeMongoDBStore,",
      "  cleanupMongoDBStore,",
      "  makeEnhancedMongoDBStore,",
      "  getConnectionManager,",
      "  getConnectionMetrics,",
      "  ConnectionManager,",
      "  normalizeMessageTimestamp,",
      "  shutdownSharedQueueManager,",
      "  type MongoDBStore,",
      "  type MongoDBStoreConfig,",
      "  type EnhancedMongoDBStore,",
      "  type EnhancedMongoDBStoreConfig,",
      "  type ConnectionConfig,",
      "  type ConnectionMetrics,",
      "  type ConnectionTier,",
      "  type InstanceMetrics,",
      "  type ConnectionManagerConfig,",
      "} from '@fatomate/baileys-mongodb-store';",
      "",
      "export type VerifiedConsumerSurface = {",
      "  makeMongoDBStore: typeof makeMongoDBStore;",
      "  cleanupMongoDBStore: typeof cleanupMongoDBStore;",
      "  makeEnhancedMongoDBStore: typeof makeEnhancedMongoDBStore;",
      "  getConnectionManager: typeof getConnectionManager;",
      "  getConnectionMetrics: typeof getConnectionMetrics;",
      "  ConnectionManager: typeof ConnectionManager;",
      "  normalizeMessageTimestamp: typeof normalizeMessageTimestamp;",
      "  shutdownSharedQueueManager: typeof shutdownSharedQueueManager;",
      "  storeUri: MongoDBStoreConfig['uri'];",
      "  storeInstance: MongoDBStore;",
      "  enhancedConnection: EnhancedMongoDBStoreConfig['connectionConfig'];",
      "  enhancedStore: EnhancedMongoDBStore;",
      "  canStoreLidMappings: EnhancedMongoDBStore['canStoreLidMappings'];",
      "  storeLookedUpLidMapping: EnhancedMongoDBStore['storeLookedUpLidMapping'];",
      "  connectionTier: ConnectionConfig['tier'];",
      "  tier: ConnectionTier;",
      "  metrics: ConnectionMetrics;",
      "  instanceMetrics: InstanceMetrics;",
      "  managerConfig: ConnectionManagerConfig;",
      "};",
      "",
    ].join('\n');

    const tsconfigPath = path.join(consumerDir, 'tsconfig.json');
    fs.writeFileSync(path.join(consumerDir, 'consumer.ts'), consumerTs, 'utf8');
    fs.writeFileSync(
      tsconfigPath,
      JSON.stringify(
        {
          compilerOptions: {
            target: 'ES2020',
            module: 'nodenext',
            moduleResolution: 'nodenext',
            lib: ['ES2020'],
            strict: true,
            noEmit: true,
            skipLibCheck: true,
            esModuleInterop: true,
            types: ['node'],
            typeRoots: [path.join(REPO_ROOT, 'node_modules', '@types')],
          },
          include: ['consumer.ts'],
        },
        null,
        2,
      ) + '\n',
      'utf8',
    );

    // 1. Standard consumer compilation via repo tsc CLI.
    run(repoTsc, ['--project', tsconfigPath], { cwd: consumerDir });

    // 2. Strict skipLibCheck=false validation of consumer.ts and all owned package .d.ts files.
    const strictStats = checkPackageDeclarationsStrict(consumerDir, tsconfigPath, pkg.name);

    // 3. CommonJS runtime export verification against the installed tarball.
    const cjsCheckScript = `
      const mod = require('@fatomate/baileys-mongodb-store');
      const expected = ${JSON.stringify(EXPECTED_RUNTIME_EXPORTS)};
      const missing = expected.filter((name) => typeof mod[name] !== 'function');
      if (missing.length > 0) {
        console.error('Missing or non-function CommonJS exports:', missing.join(', '));
        process.exit(1);
      }
      console.log('Verified CommonJS exports (' + expected.length + '): ' + expected.join(', '));
    `;
    const cjsStdout = run(process.execPath, ['-e', cjsCheckScript], {
      cwd: consumerDir,
    });

    console.log(
      `Packed consumer verification passed for ${packInfo.name}@${packInfo.version} ` +
        `(${packInfo.files.length} files, owned_dts_strict=${strictStats.ownedChecked}, ` +
        `third_party_peer_diags_ignored=${strictStats.thirdPartyIgnored}).`,
    );
    process.stdout.write(cjsStdout);
  } finally {
    fs.rmSync(tmpRoot, { recursive: true, force: true });
  }
}

try {
  main();
} catch (error) {
  console.error(error instanceof Error ? error.message : String(error));
  if (error && error.stdout) {
    process.stderr.write(String(error.stdout));
  }
  if (error && error.stderr) {
    process.stderr.write(String(error.stderr));
  }
  process.exit(1);
}
