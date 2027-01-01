package com.valdroid;

import android.content.Context;
import android.util.Log;

import java.io.File;
import java.io.FileOutputStream;
import java.io.RandomAccessFile;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.lang.reflect.Field;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import kotlinx.coroutines.Deferred;
import kotlinx.coroutines.GlobalScope;

import in.dragonbra.javasteam.enums.EDepotFileFlag;
import in.dragonbra.javasteam.enums.EResult;
import in.dragonbra.javasteam.steam.cdn.Client;
import in.dragonbra.javasteam.steam.cdn.Server;
import in.dragonbra.javasteam.steam.handlers.steamapps.PICSRequest;
import in.dragonbra.javasteam.steam.handlers.steamapps.PICSProductInfo;
import in.dragonbra.javasteam.steam.handlers.steamapps.SteamApps;
import in.dragonbra.javasteam.steam.handlers.steamapps.callback.DepotKeyCallback;
import in.dragonbra.javasteam.steam.handlers.steamapps.callback.PICSProductInfoCallback;
import in.dragonbra.javasteam.steam.handlers.steamapps.callback.PICSTokensCallback;
import in.dragonbra.javasteam.steam.handlers.steamcontent.CDNAuthToken;
import in.dragonbra.javasteam.steam.handlers.steamcontent.SteamContent;
import in.dragonbra.javasteam.steam.handlers.steamuser.SteamUser;
import in.dragonbra.javasteam.steam.handlers.steamuser.callback.LoggedOnCallback;
import in.dragonbra.javasteam.steam.steamclient.SteamClient;
import in.dragonbra.javasteam.steam.steamclient.callbackmgr.CallbackManager;
import in.dragonbra.javasteam.steam.steamclient.callbacks.ConnectedCallback;
import in.dragonbra.javasteam.steam.steamclient.callbacks.DisconnectedCallback;
import in.dragonbra.javasteam.types.AsyncJobMultiple;
import in.dragonbra.javasteam.types.ChunkData;
import in.dragonbra.javasteam.types.DepotManifest;
import in.dragonbra.javasteam.types.FileData;
import in.dragonbra.javasteam.util.log.DefaultLogListener;
import in.dragonbra.javasteam.util.log.LogManager;

/**
 * Anonymous SkyTools/luatools/dollintools game downloader via JavaSteam SteamPipe.
 *
 * <p>Flow:
 * <ol>
 *   <li>anon logon to Steam</li>
 *   <li>PICS product info for the app → depot IDs</li>
 *   <li>depot decryption key (anonymous, works for public depots)</li>
 *   <li>CDN servers → manifest request code → download manifest</li>
 *   <li>download + decrypt + decompress each depot chunk</li>
 *   <li>write depot .manifest files into depotcache/ so Steam thinks the app is owned</li>
 *   <li>write appid.lua ownership stub into scripts/</li>
 * </ol>
 *
 * Runs on a background thread (implements Runnable). One terminal {@link Listener#onDone} call.
 */
public class SkyToolsDownloader implements Runnable, Cancellable {

    private static final String TAG = "ValDroid/SkyTools";

    public interface Listener {
        void onLog(String line);
        default void onPercent(int percent) {}
        void onDone(String message);
    }

    private final Context context;
    private final Listener listener;
    private final int appId;
    private final File depotCacheDir;
    private final File scriptsDir;

    private volatile boolean cancelled;
    private SteamClient steamClient;
    private CallbackManager callbackManager;

    public SkyToolsDownloader(Context context, int appId, File gameDir,
                              Listener listener) {
        this.context = context;
        this.appId = appId;
        this.depotCacheDir = gameDir;
        this.scriptsDir = new File(gameDir, "scripts");
        this.listener = listener;
    }

    @Override
    public void run() {
        String message = "cancelled";
        try {
            if (cancelled) { listener.onDone(message); return; }

            progress("anon logon → Steam");
            steamClient = new SteamClient();
            callbackManager = new CallbackManager(steamClient);
            LogManager.addListener(new DefaultLogListener());

            LoggedOnCallback loggedOn = awaitLoggedOn();
            if (cancelled) { message = "cancelled"; listener.onDone(message); return; }
            if (loggedOn == null) {
                message = "anon logon failed: disconnected";
                progress("✗ " + message);
                listener.onDone(message);
                return;
            }
            if (loggedOn.getResult() != EResult.OK) {
                message = "anon logon failed: " + loggedOn.getResult();
                progress("✗ " + message);
                listener.onDone(message);
                return;
            }
            progress("anon logon OK");

            SteamApps apps = steamClient.getHandler(SteamApps.class);
            SteamContent content = steamClient.getHandler(SteamContent.class);
            Client cdn = new Client(steamClient);

            // Resolve depots for the app via PICS.
            int[] depots = resolveDepots(apps);
            if (cancelled) { message = "cancelled"; listener.onDone(message); return; }
            if (depots.length == 0) {
                message = "no depots found for app " + appId;
                progress("✗ " + message);
                listener.onDone(message);
                return;
            }
            progress("depots: " + java.util.Arrays.toString(depots));

            List<Server> servers = awaitServers(content);
            if (cancelled) { message = "cancelled"; listener.onDone(message); return; }
            if (servers == null || servers.isEmpty()) {
                message = "no CDN servers";
                progress("✗ " + message);
                listener.onDone(message);
                return;
            }

            int okDepots = 0;
            for (int depot : depots) {
                if (cancelled) { message = "cancelled"; break; }
                if (downloadDepot(content, cdn, apps, depot, servers)) {
                    okDepots++;
                }
            }

            // Ownership stub: appid.lua in scripts/ makes Steam believe the app is owned.
            try { writeOwnershipStub(); } catch (Exception e) {
                Log.w(TAG, "ownership stub failed", e);
            }

            message = "done: " + okDepots + "/" + depots.length + " depots downloaded";
            progress("✓ " + message);
            listener.onDone(message);
        } catch (Throwable t) {
            Log.e(TAG, "SkyTools download crashed", t);
            message = "error: " + describe(t);
            progress("✗ " + message);
            try { listener.onDone(message); } catch (Throwable ignored) {}
        } finally {
            try { if (steamClient != null) steamClient.disconnect(); } catch (Throwable ignored) {}
        }
    }

    @Override
    public void cancel() {
        cancelled = true;
    }

    private boolean running() {
        return !cancelled;
    }

    private void progress(String msg) {
        Log.d(TAG, msg);
        if (listener != null) listener.onLog(msg);
    }

    private static String describe(Throwable t) {
        if (t == null) return "null";
        String m = t.getMessage();
        return t.getClass().getSimpleName() + (m != null ? (": " + m) : "");
    }

    /* ---------------------------------------------------------------- logon */

    private LoggedOnCallback awaitLoggedOn() throws Exception {
        final LoggedOnCallback[] result = new LoggedOnCallback[1];
        final boolean[] disconnected = new boolean[1];

        callbackManager.subscribe(ConnectedCallback.class, cb -> {
            SteamUser user = steamClient.getHandler(SteamUser.class);
            user.logOnAnonymous();
        });
        callbackManager.subscribe(LoggedOnCallback.class, cb -> {
            result[0] = cb;
        });
        callbackManager.subscribe(DisconnectedCallback.class, cb -> {
            disconnected[0] = true;
        });

        steamClient.connect();
        long deadline = System.currentTimeMillis() + 60000;
        while (result[0] == null && running() && !disconnected[0]) {
            callbackManager.runWaitCallbacks(200);
            if (System.currentTimeMillis() > deadline) {
                steamClient.disconnect();
                throw new TimeoutException("anon logon timed out");
            }
        }
        return result[0]; // null if disconnected before logon → handled in run()
    }

    /* ---------------------------------------------------------------- depots */

    private int[] resolveDepots(SteamApps apps) throws Exception {
        PICSTokensCallback tk = apps.picsGetAccessTokens(
                Collections.singletonList(appId),
                Collections.<Integer>emptyList())
                .toFuture().get(30, TimeUnit.SECONDS);
        Long token = null;
        try {
            token = tk.getAppTokens().get(appId);
        } catch (Throwable ignored) {}

        PICSRequest req = new PICSRequest(appId, token != null ? token : 0L);
        AsyncJobMultiple.ResultSet<PICSProductInfoCallback> rs =
                apps.picsGetProductInfo(
                        Collections.singletonList(req),
                        Collections.<PICSRequest>emptyList())
                        .toFuture().get(60, TimeUnit.SECONDS);

        // PICS product info → depot IDs (pattern from SteamAnonModDownloader)
        List<Integer> depots = new ArrayList<>();
        for (PICSProductInfoCallback cb : rs.getResults()) {
            PICSProductInfo app = cb.getApps().get(appId);
            if (app == null) continue;
            Object depotsKV = app.getKeyValues().get("depots");
            if (depotsKV == null) continue;
            // KeyValue.children is a Map<String, KeyValue> — access via reflection
            Field childrenField = null;
            try {
                childrenField = depotsKV.getClass().getDeclaredField("children");
            } catch (NoSuchFieldException ignored) {}
            if (childrenField == null) continue;
            childrenField.setAccessible(true);
            try {
                @SuppressWarnings("unchecked")
                java.util.Map<String, ?> children = (java.util.Map<String, ?>) childrenField.get(depotsKV);
                if (children == null) continue;
                for (String depotIdStr : children.keySet()) {
                    try { depots.add(Integer.parseInt(depotIdStr)); }
                    catch (NumberFormatException ignored) {}
                }
            } catch (IllegalAccessException ignored) {}
        }
        int[] out = new int[depots.size()];
        for (int i = 0; i < depots.size(); i++) out[i] = depots.get(i);
        return out;
    }

    private List<Server> awaitServers(SteamContent content) throws Exception {
        Deferred<List<Server>> deferred = content.getServersForSteamPipe(null, null, GlobalScope.INSTANCE);
        return awaitDeferred(deferred, 30000);
    }

    /* ---------------------------------------------------------------- depot download */

    private boolean downloadDepot(SteamContent content, Client cdn, SteamApps apps,
                                  int depot, List<Server> servers) throws Exception {
        if (!running()) return false;

        // Depot decryption key.
        DepotKeyCallback dk = apps.getDepotDecryptionKey(depot, appId)
                .toFuture().get(30, TimeUnit.SECONDS);
        if (dk.getResult() != EResult.OK || dk.getDepotKey() == null || dk.getDepotKey().length != 32) {
            progress("✗ depot " + depot + ": no key (result=" + dk.getResult() + ")");
            return false;
        }
        byte[] depotKey = dk.getDepotKey();

        // Manifest request code + manifest.
        long requestCode = awaitManifestRequestCode(content, depot, servers);
        if (!running()) return false;
        if (requestCode <= 0) {
            progress("✗ depot " + depot + ": no manifest request code");
            return false;
        }

        DepotManifest manifest = null;
        Exception lastErr = null;
        Map<String, String> tokenCache = new HashMap<>();
        int firstGood = -1;
        for (int i = 0; i < servers.size(); i++) {
            Server s = servers.get(i);
            try {
                manifest = cdn.downloadManifestFuture(depot, 0L, requestCode, s,
                        depotKey, null, cdnTokenFor(content, appId, depot, s, tokenCache))
                        .get(90, TimeUnit.SECONDS);
                firstGood = i;
                break;
            } catch (Exception e) {
                lastErr = e;
                Log.w(TAG, "manifest via " + hostOf(s) + " failed: " + describe(e));
            }
        }
        if (manifest == null) {
            progress("✗ depot " + depot + ": manifest failed: " + describe(lastErr));
            return false;
        }

        List<FileData> files = manifest.getFiles();
        long totalBytes = 0;
        for (FileData f : files) {
            if (!f.getFlags().contains(EDepotFileFlag.Directory)) totalBytes += f.getTotalSize();
        }

        int serverIdx = Math.max(firstGood, 0);
        long doneBytes = 0;
        int lastPct = -1;
        for (FileData f : files) {
            if (!running()) return false;
            String rel = sanitizeRel(f.getFileName());
            if (rel == null) continue;
            File out = new File(depotCacheDir, rel);
            if (f.getFlags().contains(EDepotFileFlag.Directory)) {
                out.mkdirs();
                continue;
            }
            File parent = out.getParentFile();
            if (parent != null) parent.mkdirs();

            try (RandomAccessFile raf = new RandomAccessFile(out, "rw")) {
                if (f.getTotalSize() > 0) raf.setLength(f.getTotalSize());
                for (ChunkData chunk : f.getChunks()) {
                    if (!running()) return false;
                    byte[] dest = new byte[Math.max(chunk.getCompressedLength(), chunk.getUncompressedLength())];
                    int written = -1;
                    Exception chunkErr = null;
                    int tries = Math.min(Math.max(servers.size(), 4), 8);
                    for (int t = 0; t < tries && written < 0; t++) {
                        Server s = servers.get(serverIdx % servers.size());
                        try {
                            written = cdn.downloadDepotChunkFuture(depot, chunk, s, dest, depotKey, null,
                                    cdnTokenFor(content, appId, depot, s, tokenCache)).get(180, TimeUnit.SECONDS);
                        } catch (Exception e) {
                            chunkErr = e;
                            Log.w(TAG, "chunk via " + hostOf(s) + " failed (try " + (t + 1) + "): " + describe(e));
                            serverIdx++;
                            Thread.sleep(400);
                        }
                    }
                    if (written < 0) {
                        throw chunkErr != null ? chunkErr : new java.io.IOException("chunk download failed");
                    }
                    raf.seek(chunk.getOffset());
                    raf.write(dest, 0, written);
                    doneBytes += written;
                    int pct = totalBytes > 0 ? (int) (doneBytes * 100 / totalBytes) : 0;
                    if (pct != lastPct) { lastPct = pct; listener.onPercent(pct); }
                }
            }
        }
        progress("depot " + depot + " OK (" + (doneBytes / 1024 / 1024) + " MB)");
        return true;
    }

    private long awaitManifestRequestCode(SteamContent content, int depot, List<Server> servers) throws Exception {
        long code = 0;
        Exception lastErr = null;
        for (Server s : servers) {
            if (!running()) break;
            try {
                code = awaitDeferred(
                        content.getManifestRequestCode(depot, appId, 0L, "public", null,
                                GlobalScope.INSTANCE), 30000);
                if (code > 0) return code;
            } catch (Exception e) {
                lastErr = e;
                Log.w(TAG, "manifest request via " + hostOf(s) + " failed: " + describe(e));
            }
        }
        return code;
    }

    /* ---------------------------------------------------------------- CDN token */

    private String cdnTokenFor(SteamContent content, int appId, int depot, Server s, Map<String, String> cache) {
        String host = hostOf(s);
        if (host == null) return null;
        if (cache.containsKey(host)) return cache.get(host);
        String token = null;
        try {
            CDNAuthToken tok = awaitDeferred(
                    content.getCDNAuthToken(appId, depot, host, GlobalScope.INSTANCE), 15000);
            if (tok != null && tok.getResult() == EResult.OK) token = tok.getToken();
        } catch (Throwable ignored) { /* public content usually doesn't need a token */ }
        cache.put(host, token);
        return token;
    }

    private static String hostOf(Server s) {
        if (s == null) return null;
        String h = s.getHost();
        if (h == null) h = s.getVHost();
        return h;
    }

    /* ---------------------------------------------------------------- ownership stub */

    private void writeOwnershipStub() throws Exception {
        scriptsDir.mkdirs();
        File lua = new File(scriptsDir, appId + ".lua");
        try (FileOutputStream os = new FileOutputStream(lua)) {
            os.write(("-- appid.lua ownership stub for app " + appId + "\n"
                    + "return {\n"
                    + "  appid = " + appId + ",\n"
                    + "  owned = true,\n"
                    + "}\n").getBytes(java.nio.charset.StandardCharsets.UTF_8));
        }
    }

    /* ---------------------------------------------------------------- helpers */

    private static String sanitizeRel(String name) {
        if (name == null) return null;
        String rel = name.replace('\\', '/');
        while (rel.startsWith("/")) rel = rel.substring(1);
        if (rel.isEmpty() || rel.contains("../")) return null;
        return rel;
    }

    /** Await a Kotlin Deferred from Java without coroutine interop: poll completion, then read it. */
    @SuppressWarnings("unchecked")
    private static <T> T awaitDeferred(Deferred<T> d, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (!d.isCompleted()) {
            if (System.currentTimeMillis() > deadline) throw new TimeoutException("deferred timed out");
            Thread.sleep(40);
        }
        return (T) d.getCompleted();
    }
}
