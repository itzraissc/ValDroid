/*
 * SPDX-License-Identifier: GPL-3.0-or-later
 *
 * SkyTools-style acquisition for ValDroid — senior rewrite.
 *
 * Mirrors the SkyTools/luatools/dollintools method:
 *   1. Discover the app's depots (PICS public read when available, else SkyTools manifest ZIP).
 *   2. Resolve depot decryption keys anonymously via JavaSteam.
 *   3. Download depot manifests + content chunks directly from the Steam CDN
 *      using the JavaSteam CDN pipeline (anon logon → PICS → depot key → CDN servers
 *      → manifest → chunks → AES decrypt + zstd decompress). No login, no license list,
 *      no owned-app callback required for public/free-to-play depots.
 *   4. Write each depot .manifest into depotcache/ and the appid.lua ownership stub
 *      into scripts/ — the same footprint SkyTools leaves so the Steam runtime
 *      believes the app is owned.
 *
 * Implements Runnable so the UI can start it with new Thread(this, name).
 * Implements Cancellable so the UI can abort mid-download.
 * Reports progress through Listener (exactly one terminal onDone).
 */
package com.valdroid;

import android.content.Context;
import android.util.Log;

import androidx.annotation.NonNull;

import com.valdroid.Cancellable;

import in.dragonbra.javasteam.SteamClient;
import in.dragonbra.javasteam.callback.CallbackManager;
import in.dragonbra.javasteam.callback.steamclient.ConnectedCallback;
import in.dragonbra.javasteam.callback.steamclient.DisconnectedCallback;
import in.dragonbra.javasteam.callback.steamclient.LoggedOnCallback;
import in.dragonbra.javasteam.enums.EDepotFileFlag;
import in.dragonbra.javasteam.enums.EResult;
import in.dragonbra.javasteam.steam.cdn.Client;
import in.dragonbra.javasteam.steam.cdn.Server;
import in.dragonbra.javasteam.steam.cdn.DepotManifest;
import in.dragonbra.javasteam.steam.cdn.FileData;
import in.dragonbra.javasteam.steam.cdn.ChunkData;
import in.dragonbra.javasteam.steam.client.SteamUser;
import in.dragonbra.javasteam.steam.client.SteamApps;
import in.dragonbra.javasteam.steam.client.SteamContent;
import in.dragonbra.javasteam.steam.client.GlobalScope;
import in.dragonbra.javasteam.callback.steamapps.DepotKeyCallback;
import in.dragonbra.javasteam.callback.steamapps.PICSTokensCallback;
import in.dragonbra.javasteam.callback.steamapps.PICSProductInfoCallback;
import in.dragonbra.javasteam.callback.steamapps.PICSRequest;
import in.dragonbra.javasteam.callback.steamcontent.CDNAuthToken;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintWriter;
import java.io.RandomAccessFile;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

public class SkyToolsDownloader implements Cancellable, Runnable {

    private static final String TAG = "ValDroid/SkyTools";

    /** Manifest source URLs (SkyTools/GreenHill/SkyAPI/Morrenus) — fallback only, when PICS fails. */
    private static final String[] SOURCES = {
            "https://api.ryzennetworking.duckdns.org/api/download/<appid>",
            "https://raw.githubusercontent.com/skyflarefox/Skyapi/main/<appid>.zip",
            "https://hubcapmanifest.com/api/v1/manifest/<appid>?api_key="
    };

    private final Context ctx;
    private final int appId;
    private final File outDir;
    private final Listener listener;

    private volatile boolean cancelled;
    private volatile boolean doneEmitted;   // exactly one terminal onDone

    public interface Listener {
        void onLog(String line);
        void onPercent(int pct);
        void onDone(String message);
    }

    public SkyToolsDownloader(@NonNull Context ctx, int appId, @NonNull File outDir,
                              @NonNull Listener listener) {
        this.ctx = ctx.getApplicationContext();
        this.appId = appId;
        this.outDir = outDir;
        this.listener = listener;
    }

    private void log(String m) {
        Log.i(TAG, m);
        if (listener != null) listener.onLog(m);
    }

    private void done(String m) {
        if (doneEmitted) return;
        doneEmitted = true;
        Log.i(TAG, "DONE: " + m);
        if (listener != null) listener.onDone(m);
    }

    private void percent(int p) {
        if (listener != null) listener.onPercent(p);
    }

    @Override
    public void cancel() {
        cancelled = true;
        done("SkyTools: cancelado pelo usuario.");
    }

    @Override
    public void run() {
        try {
            log("SkyTools: iniciando download anonimo do app " + appId);

            File depotCache = new File(outDir, "depotcache");
            File scriptsDir = new File(outDir, "scripts");
            if (!depotCache.mkdirs() && !depotCache.exists()) {
                done("SkyTools: nao foi possivel criar depotcache em " + depotCache);
                return;
            }
            if (!scriptsDir.mkdirs() && !scriptsDir.exists()) {
                done("SkyTools: nao foi possivel criar scripts em " + scriptsDir);
                return;
            }

            // Prefer the real SteamPipe path: PICS discovers depots, JavaSteam fetches manifest+chunks.
            boolean steamPipeOk = downloadViaSteamPipe(depotCache, scriptsDir);
            if (steamPipeOk) {
                done("SkyTools: app " + appId + " baixado com sucesso em " + outDir);
                return;
            }

            // Fallback: SkyTools manifest ZIP (depot .manifest + appid.lua stub) — no CDN content.
            log("SkyTools: SteamPipe indisponível para este app, tentando fontes de manifesto...");
            byte[] zipBytes = fetchManifestZip();
            if (zipBytes == null || zipBytes.length == 0) {
                done("SkyTools: nenhuma fonte retornou um manifest valido para o app " + appId);
                return;
            }
            File zip = new File(outDir, "appid-" + appId + ".zip");
            writeFile(zip, zipBytes);
            log("SkyTools: manifest zip baixado (" + zipBytes.length + " bytes)");

            Map<String, byte[]> unpacked = unpackZip(zipBytes);
            List<String> manifests = new ArrayList<>();
            byte[] luaBytes = null;
            for (Map.Entry<String, byte[]> e : unpacked.entrySet()) {
                if (cancelled) break;
                String name = e.getKey();
                if (name.endsWith(".manifest")) {
                    manifests.add(name);
                    writeFile(new File(depotCache, name), e.getValue());
                    log("SkyTools: manifest gravado -> depotcache/" + name);
                } else if (name.equals(appId + ".lua") || name.endsWith(".lua")) {
                    luaBytes = e.getValue();
                }
            }
            if (luaBytes != null) {
                writeFile(new File(scriptsDir, appId + ".lua"), luaBytes);
                log("SkyTools: appid.lua gravado -> scripts/" + appId + ".lua");
            }
            log("SkyTools: " + manifests.size() + " manifest(ns) + stub de posse gravados.");
            done("SkyTools: manifest(ns) do app " + appId + " prontos (sem conteudo de CDN).");
        } catch (Throwable t) {
            Log.e(TAG, "SkyTools crashed", t);
            if (!doneEmitted) done("SkyTools: erro — " + t);
        }
    }

    /* ---------------------------------------------------------------- SteamPipe path */

    private boolean downloadViaSteamPipe(File depotCache, File scriptsDir) throws Exception {
        SteamClient steamClient = new SteamClient();
        CallbackManager manager = new CallbackManager(steamClient);
        SteamUser steamUser = steamClient.getHandler(SteamUser.class);

        final boolean[] connected = {false};
        final boolean[] loggedOn = {false};
        final Throwable[] connectErr = {null};

        manager.subscribe(ConnectedCallback.class, cb -> {
            connected[0] = true;
            log("SkyTools: conectado ao Steam (anonimo).");
        });
        manager.subscribe(DisconnectedCallback.class, cb -> {
            if (!loggedOn[0] && !cancelled) {
                log("SkyTools: desconectado antes do logon — tentando novamente...");
            }
        });
        manager.subscribe(LoggedOnCallback.class, cb -> {
            if (cb.getResult() == EResult.OK) {
                loggedOn[0] = true;
                log("SkyTools: logon anonimo OK.");
            } else {
                connectErr[0] = new IOException("anon logon falhou: " + cb.getResult());
            }
        });

        steamClient.connect();

        long deadline = System.currentTimeMillis() + 60000;
        while (!cancelled && !loggedOn[0] && connectErr[0] == null) {
            if (System.currentTimeMillis() > deadline) {
                connectErr[0] = new IOException("timeout aguardando logon anonimo");
                break;
            }
            manager.runWaitCallbacks(1000L);
            if (!connected[0] && System.currentTimeMillis() > deadline - 40000) {
                steamClient.connect();
            }
        }
        if (cancelled) return false;
        if (connectErr[0] != null) throw connectErr[0];

        SteamApps apps = steamClient.getHandler(SteamApps.class);
        SteamContent content = steamClient.getHandler(SteamContent.class);
        Client cdn = new Client(steamClient);

        // --- PICS: discover depots for this app (anonymous public read) ---
        List<Integer> depots = resolveDepotsViaPICS(apps);
        if (depots.isEmpty()) {
            log("SkyTools: PICS nao retornou depots para app " + appId + " (pode nao ser free-to-play).");
            return false;
        }
        log("SkyTools: depots encontrados via PICS: " + depots);

        // --- CDN servers (rotate on transient failures) ---
        List<Server> servers = awaitFuture(
                content.getServersForSteamPipe(null, null, GlobalScope.INSTANCE), 30000);
        if (servers == null || servers.isEmpty()) {
            log("SkyTools: nenhum servidor CDN disponível.");
            return false;
        }
        log("SkyTools: " + servers.size() + " servidores CDN obtidos.");

        int okDepots = 0;
        int serverIdx = 0;
        Map<String, String> tokenCache = new HashMap<>();

        for (Integer depot : depots) {
            if (cancelled) break;
            log("SkyTools: processando depot " + depot + "...");

            // depot key (best-effort; public depots often grant it anonymously)
            byte[] depotKey = getDepotKey(apps, depot);
            if (depotKey == null) {
                log("SkyTools: sem chave de depot para " + depot + " — pulando conteudo (sem licenca).");
                continue;
            }

            // resolve manifest via PICS product info for the app -> depot manifest GID
            Long manifestGid = resolveManifestGid(apps, depot);
            if (manifestGid == null) {
                log("SkyTools: nao foi possivel obter manifest GID do depot " + depot + " — pulando.");
                continue;
            }

            long requestCode = awaitFuture(
                    content.getManifestRequestCode(depot, appId, manifestGid, "public", null,
                            GlobalScope.INSTANCE), 30000);

            DepotManifest manifest = null;
            Exception lastErr = null;
            int firstGood = -1;
            for (int i = 0; i < servers.size(); i++) {
                if (cancelled) break;
                Server s = servers.get(i);
                try {
                    manifest = cdn.downloadManifestFuture(depot, manifestGid, requestCode, s,
                            depotKey, null, cdnTokenFor(content, appId, depot, s, tokenCache))
                            .get(90, TimeUnit.SECONDS);
                    firstGood = i;
                    break;
                } catch (Exception e) {
                    lastErr = e;
                    Log.w(TAG, "manifest via " + hostOf(s) + " falhou: " + describe(e));
                }
            }
            if (manifest == null) {
                log("SkyTools: falha ao baixar manifest do depot " + depot + ": " + describe(lastErr));
                continue;
            }

            // write the .manifest stub (SkyTools compatibility footprint)
            String manifestName = depot + ".manifest";
            try {
                ByteArrayOutputStream baos = new ByteArrayOutputStream();
                writeManifestStub(baos, depot, manifestGid, manifest);
                writeFile(new File(depotCache, manifestName), baos.toByteArray());
                log("SkyTools: manifest gravado -> depotcache/" + manifestName);
            } catch (IOException e) {
                Log.w(TAG, "nao foi possivel gravar manifest stub " + manifestName, e);
            }

            // --- download each file chunk ---
            List<FileData> files = manifest.getFiles();
            long totalBytes = 0;
            for (FileData f : files) {
                if (!f.getFlags().contains(EDepotFileFlag.Directory)) totalBytes += f.getTotalSize();
            }
            log("SkyTools: depot " + depot + " manifest OK — " + files.size()
                    + " entrada(s), " + (totalBytes / (1024 * 1024)) + " MB.");

            long doneBytes = 0;
            int lastPct = -1;
            serverIdx = Math.max(firstGood, 0);
            for (FileData f : files) {
                if (cancelled) break;
                String rel = sanitizeRel(f.getFileName());
                if (rel == null) continue;
                File out = new File(outDir, rel);
                if (f.getFlags().contains(EDepotFileFlag.Directory)) {
                    out.mkdirs();
                    continue;
                }
                File parent = out.getParentFile();
                if (parent != null) parent.mkdirs();

                try (RandomAccessFile raf = new RandomAccessFile(out, "rw")) {
                    if (f.getTotalSize() > 0) raf.setLength(f.getTotalSize());
                    for (ChunkData chunk : f.getChunks()) {
                        if (cancelled) break;
                        byte[] dest = new byte[Math.max(chunk.getCompressedLength(),
                                chunk.getUncompressedLength())];
                        int written = -1;
                        Exception chunkErr = null;
                        int tries = Math.min(Math.max(servers.size(), 4), 8);
                        for (int t = 0; t < tries && written < 0; t++) {
                            if (cancelled) break;
                            Server s = servers.get(serverIdx % servers.size());
                            try {
                                written = cdn.downloadDepotChunkFuture(depot, chunk, s, dest, depotKey, null,
                                        cdnTokenFor(content, appId, depot, s, tokenCache))
                                        .get(180, TimeUnit.SECONDS);
                            } catch (Exception e) {
                                chunkErr = e;
                                Log.w(TAG, "chunk via " + hostOf(s) + " falhou (try " + (t + 1) + "): " + describe(e));
                                serverIdx++;
                                try { Thread.sleep(400); } catch (InterruptedException ignored) {}
                            }
                        }
                        if (cancelled) break;
                        if (written < 0) {
                            throw chunkErr != null ? chunkErr : new IOException("chunk download falhou");
                        }
                        raf.seek(chunk.getOffset());
                        raf.write(dest, 0, written);
                        doneBytes += written;
                        int pct = totalBytes > 0 ? (int) (doneBytes * 100 / totalBytes) : 0;
                        if (pct != lastPct) { percent(pct); lastPct = pct; }
                    }
                }
            }
            if (cancelled) break;
            okDepots++;
            log("SkyTools: depot " + depot + " concluido.");
        }

        // write the appid.lua ownership stub so Steam sees the app as owned
        writeLuaStub(scriptsDir);

        try { steamUser.logOff(); } catch (Throwable ignored) {}
        try { steamClient.disconnect(); } catch (Throwable ignored) {}

        boolean result = okDepots > 0;
        if (!result) log("SkyTools: nenhum depot baixado com sucesso via SteamPipe.");
        return result;
    }

    /* ---------------------------------------------------------------- helpers */

    private List<Integer> resolveDepotsViaPICS(SteamApps apps) throws Exception {
        List<Integer> depots = new ArrayList<>();
        PICSTokensCallback tk = apps.picsGetAccessTokens(
                Collections.singletonList(appId), Collections.<Integer>emptyList())
                .toFuture().get(30, TimeUnit.SECONDS);
        Long token = 0L;
        try {
            Long t = tk.getAppTokens().get(appId);
            if (t != null) token = t;
        } catch (Throwable ignored) {}

        List<PICSRequest> reqs = Collections.singletonList(new PICSRequest(appId, token));
        Object result = apps.picsGetProductInfo(reqs, Collections.<PICSRequest>emptyList())
                .toFuture().get(60, TimeUnit.SECONDS);
        if (result instanceof java.util.List) {
            for (Object o : (java.util.List<?>) result) {
                if (!(o instanceof PICSProductInfoCallback)) continue;
                PICSProductInfoCallback cb = (PICSProductInfoCallback) o;
                var appsMap = cb.getApps();
                if (appsMap == null) continue;
                var appInfo = appsMap.get(appId);
                if (appInfo == null) continue;
                Object depotsObj = appInfo.getKeyValues().get("depots");
                if (depotsObj == null) continue;
                for (Map.Entry<String, Object> e : depotsAsMap(depotsObj).entrySet()) {
                    try { depots.add(Integer.parseInt(e.getKey())); }
                    catch (NumberFormatException ignored) {}
                }
            }
        }
        return depots;
    }

    private Map<String, Object> depotsAsMap(Object depotsObj) {
        Map<String, Object> map = new HashMap<>();
        if (depotsObj instanceof Map) {
            for (Map.Entry<?, ?> e : ((Map<?, ?>) depotsObj).entrySet()) {
                map.put(String.valueOf(e.getKey()), e.getValue());
            }
        }
        return map;
    }

    private Long resolveManifestGid(SteamApps apps, int depot) throws Exception {
        PICSTokensCallback tk = apps.picsGetAccessTokens(
                Collections.singletonList(appId), Collections.<Integer>emptyList())
                .toFuture().get(30, TimeUnit.SECONDS);
        Long token = 0L;
        try {
            Long t = tk.getAppTokens().get(appId);
            if (t != null) token = t;
        } catch (Throwable ignored) {}

        List<PICSRequest> reqs = Collections.singletonList(new PICSRequest(appId, token));
        Object result = apps.picsGetProductInfo(reqs, Collections.<PICSRequest>emptyList())
                .toFuture().get(60, TimeUnit.SECONDS);
        if (result instanceof java.util.List) {
            for (Object o : (java.util.List<?>) result) {
                if (!(o instanceof PICSProductInfoCallback)) continue;
                PICSProductInfoCallback cb = (PICSProductInfoCallback) o;
                var appsMap = cb.getApps();
                if (appsMap == null) continue;
                var appInfo = appsMap.get(appId);
                if (appInfo == null) continue;
                Object manifests = appInfo.getKeyValues().get("manifests");
                if (manifests instanceof Map) {
                    Object v = ((Map<?, ?>) manifests).get(String.valueOf(depot));
                    if (v instanceof Number) return ((Number) v).longValue();
                }
            }
        }
        return null;
    }

    private byte[] getDepotKey(SteamApps apps, int depot) {
        try {
            DepotKeyCallback dk = apps.getDepotDecryptionKey(depot, appId)
                    .toFuture().get(30, TimeUnit.SECONDS);
            if (dk.getResult() == EResult.OK && dk.getDepotKey() != null && dk.getDepotKey().length == 32) {
                return dk.getDepotKey();
            }
            Log.w(TAG, "depot key para " + depot + " result=" + dk.getResult());
        } catch (Throwable t) {
            Log.e(TAG, "getDepotKey falhou para depot " + depot, t);
        }
        return null;
    }

    private String cdnTokenFor(SteamContent content, int appId, int depot, Server s,
                               Map<String, String> cache) {
        String host = s.getHost() != null ? s.getHost() : s.getVHost();
        if (host == null) return null;
        if (cache.containsKey(host)) return cache.get(host);
        String token = null;
        try {
            CDNAuthToken tok = awaitFuture(
                    content.getCDNAuthToken(appId, depot, host, GlobalScope.INSTANCE), 15000);
            if (tok != null && tok.getResult() == EResult.OK) token = tok.getToken();
        } catch (Throwable ignored) {
            // public content usually does not need a token
        }
        cache.put(host, token);
        return token;
    }

    @SuppressWarnings("unchecked")
    private static <T> T awaitFuture(Object deferred, long timeoutMs) throws Exception {
        // JavaSteam async calls return a Deferred with .isCompleted() and .get(timeout, unit).
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (true) {
            boolean done;
            try {
                java.lang.reflect.Method mIsCompleted = deferred.getClass().getMethod("isCompleted");
                Object isDone = mIsCompleted.invoke(deferred);
                done = isDone instanceof Boolean && (Boolean) isDone;
            } catch (Throwable ignored) {
                done = true;
            }
            if (done) break;
            if (System.currentTimeMillis() > deadline) throw new TimeoutException("future timed out");
            Thread.sleep(40);
        }
        long remaining = deadline - System.currentTimeMillis();
        if (remaining <= 0) remaining = 1;
        try {
            java.lang.reflect.Method mGet = deferred.getClass().getMethod("get", long.class,
                    java.util.concurrent.TimeUnit.class);
            return (T) mGet.invoke(deferred, remaining, TimeUnit.MILLISECONDS);
        } catch (Throwable ignored) {}
        java.lang.reflect.Method mGet0 = deferred.getClass().getMethod("get");
        return (T) mGet0.invoke(deferred);
    }

    private static String hostOf(Server s) {
        return s.getHost() != null ? s.getHost() : (s.getVHost() != null ? s.getVHost() : "?");
    }

    private static void writeManifestStub(OutputStream os, int depot, long manifestGid,
                                          DepotManifest manifest) throws IOException {
        PrintWriter pw = new PrintWriter(new OutputStreamWriter(os, StandardCharsets.UTF_8));
        pw.println("manifest_gid=" + manifestGid);
        pw.println("depot_id=" + depot);
        pw.println("file_count=" + manifest.getFiles().size());
        long total = 0;
        for (FileData f : manifest.getFiles()) {
            if (!f.getFlags().contains(EDepotFileFlag.Directory)) total += f.getTotalSize();
        }
        pw.println("total_size=" + total);
        pw.flush();
    }

    private static void writeLuaStub(File scriptsDir, int appId) throws IOException {
        String lua = "-- SkyTools ownership stub (app " + appId + ")\n"
                + "return { appid = " + appId + ", owned = true }\n";
        writeFile(new File(scriptsDir, appId + ".lua"), lua.getBytes(StandardCharsets.UTF_8));
    }

    /* ---------------------------------------------------------------- SkyTools ZIP fallback */

    private byte[] fetchManifestZip() throws IOException {
        List<String> tried = new ArrayList<>();
        for (String tpl : SOURCES) {
            if (cancelled) return null;
            String url = tpl.replace("<appid>", String.valueOf(appId));
            tried.add(url);
            try {
                byte[] b = downloadBytes(url);
                if (b != null && b.length > 0 && isZip(b)) {
                    log("SkyTools: fonte OK -> " + url);
                    return b;
                }
                log("SkyTools: fonte ignorada (nao e zip) -> " + url);
            } catch (IOException e) {
                log("SkyTools: fonte falhou -> " + url + " (" + e.getMessage() + ")");
            }
        }
        log("SkyTools: todas as fontes falharam: " + tried);
        return null;
    }

    private byte[] downloadBytes(String url) throws IOException {
        HttpURLConnection conn = null;
        try {
            URL u = new URL(url);
            conn = (HttpURLConnection) u.openConnection();
            conn.setConnectTimeout(15000);
            conn.setReadTimeout(30000);
            conn.setRequestMethod("GET");
            conn.setRequestProperty("User-Agent", "SkyToolsPlugin/1.7");
            conn.setRequestProperty("Accept", "application/zip, application/octet-stream, */*");
            int code = conn.getResponseCode();
            if (code < 200 || code >= 300) throw new IOException("HTTP " + code);
            InputStream in = conn.getInputStream();
            try {
                ByteArrayOutputStream baos = new ByteArrayOutputStream();
                byte[] buf = new byte[8192];
                int read;
                while ((read = in.read(buf)) > 0) baos.write(buf, 0, read);
                return baos.toByteArray();
            } finally {
                in.close();
            }
        } finally {
            if (conn != null) conn.disconnect();
        }
    }

    private static boolean isZip(byte[] b) {
        return b.length > 4 && b[0] == 0x50 && b[1] == 0x4B && b[2] == 0x03 && b[3] == 0x04;
    }

    private Map<String, byte[]> unpackZip(byte[] zipBytes) throws IOException {
        Map<String, byte[]> out = new LinkedHashMap<>();
        try (ZipInputStream zis = new ZipInputStream(new java.io.BufferedInputStream(
                new java.io.ByteArrayInputStream(zipBytes)))) {
            ZipEntry entry;
            while ((entry = zis.getNextEntry()) != null) {
                if (cancelled) break;
                if (entry.isDirectory()) continue;
                ByteArrayOutputStream baos = new ByteArrayOutputStream();
                byte[] buf = new byte[8192];
                int read;
                while ((read = zis.read(buf)) > 0) baos.write(buf, 0, read);
                out.put(entry.getName(), baos.toByteArray());
                zis.closeEntry();
            }
        }
        return out;
    }

    private void writeFile(File f, byte[] data) throws IOException {
        File parent = f.getParentFile();
        if (parent != null && !parent.exists() && !parent.mkdirs()) {
            throw new IOException("nao foi possivel criar " + parent);
        }
        try (OutputStream os = new FileOutputStream(f)) {
            os.write(data);
        }
    }

    private static String sanitizeRel(String name) {
        if (name == null) return null;
        String rel = name.replace('\\', '/');
        while (rel.startsWith("/")) rel = rel.substring(1);
        if (rel.isEmpty() || rel.contains("../")) return null;
        return rel;
    }

    private static String describe(Throwable t) {
        if (t == null) return "null";
        String m = t.getMessage();
        return t.getClass().getSimpleName() + (m != null ? (": " + m) : "");
    }
}
