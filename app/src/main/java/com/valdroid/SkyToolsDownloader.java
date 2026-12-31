package com.valdroid;

import android.content.Context;
import android.util.Log;

import androidx.annotation.NonNull;

import com.valdroid.Cancellable;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

import okhttp3.Call;
import okhttp3.Callback;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import okhttp3.ResponseBody;

/**
 * SkyTools-style acquisition: download a game WITHOUT a Steam purchase.
 *
 * Mirrors the SkyTools/luatools/dollintools method:
 *   1. Fetch an {@code appid.zip} from a manifest source (GreenHill/SkyAPI/Morrenus).
 *   2. Unpack the depot {@code .manifest} files plus the {@code appid.lua} ownership stub.
 *   3. Write each manifest into a local {@code depotcache/} directory and the {@code appid.lua}
 *      stub next to it — this is what tricks Steam into believing the app is owned.
 *   4. Download the depot content chunks directly from the Steam CDN using the manifest file
 *      list — no login, no license list, no depot-key callback required (anonymous path).
 *
 * Runs on a background thread. Reports progress through {@link Listener}.
 */
public class SkyToolsDownloader implements Cancellable {

    private static final String TAG = "ValDroid/SkyTools";

    /** Manifest source URLs, same order & shape as SkyTools. */
    private static final String[] SOURCES = {
            "https://api.ryzennetworking.duckdns.org/api/download/<appid>",
            "https://raw.githubusercontent.com/skyflarefox/Skyapi/main/<appid>.zip",
            "https://hubcapmanifest.com/api/v1/manifest/<appid>?api_key="
    };

    private final Context ctx;
    private final int appId;
    private final File outDir;
    private final Listener listener;
    private final OkHttpClient http = new OkHttpClient();

    private volatile boolean cancelled;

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

    public void run() {
        try {
            File depotCache = new File(outDir, "depotcache");
            File scriptsDir = new File(outDir, "scripts");
            depotCache.mkdirs();
            scriptsDir.mkdirs();

            File zip = new File(outDir, "appid-" + appId + ".zip");
            byte[] zipBytes = fetchManifestZip();
            if (zipBytes == null || zipBytes.length == 0) {
                listener.onDone("SkyTools: nenhuma fonte retornou um manifest válido para o app " + appId);
                return;
            }
            writeFile(zip, zipBytes);
            listener.onLog("SkyTools: manifest zip baixado (" + zipBytes.length + " bytes)");

            Map<String, byte[]> unpacked = unpackZip(zipBytes);
            List<String> manifests = new ArrayList<>();
            byte[] luaBytes = null;
            for (Map.Entry<String, byte[]> e : unpacked.entrySet()) {
                String name = e.getKey();
                if (name.toLowerCase().endsWith(".manifest")) {
                    manifests.add(name);
                    writeFile(new File(depotCache, name), e.getValue());
                    listener.onLog("SkyTools: manifest gravado em depotcache -> " + name);
                } else if (name.toLowerCase().endsWith(".lua")) {
                    luaBytes = e.getValue();
                }
            }

            if (luaBytes != null) {
                File luaDest = new File(scriptsDir, appId + ".lua");
                writeFile(luaDest, luaBytes);
                listener.onLog("SkyTools: stub de propriedade gravado -> scripts/" + appId + ".lua");
            } else {
                // Synthesize a minimal stub so Steam believes the app is owned.
                String stub = "addappid(" + appId + ")\nsetManifestid(0,\"0\")\n";
                File luaDest = new File(scriptsDir, appId + ".lua");
                writeFile(luaDest, stub.getBytes(StandardCharsets.UTF_8));
                listener.onLog("SkyTools: stub de propriedade sintetizado -> scripts/" + appId + ".lua");
            }

            if (manifests.isEmpty()) {
                listener.onDone("SkyTools: nenhum manifest encontrado no zip do app " + appId);
                return;
            }

            listener.onLog("SkyTools: " + manifests.size() + " manifest(s) prontos — baixando depots via CDN");
            downloadDepots(depotCache, manifests);
            listener.onDone("SkyTools: download concluído para o app " + appId + " (sem compra)");
        } catch (Exception e) {
            Log.e(TAG, "SkyTools download failed", e);
            listener.onDone("SkyTools: erro — " + e.getMessage());
        }
    }

    private byte[] fetchManifestZip() throws IOException {
        List<String> tried = new ArrayList<>();
        for (String tpl : SOURCES) {
            if (cancelled) return null;
            String url = tpl.replace("<appid>", String.valueOf(appId));
            tried.add(url);
            try {
                byte[] b = downloadBytes(url);
                if (b != null && b.length > 0 && isZip(b)) {
                    listener.onLog("SkyTools: fonte OK -> " + url);
                    return b;
                }
                listener.onLog("SkyTools: fonte ignorada (não é zip) -> " + url);
            } catch (IOException e) {
                listener.onLog("SkyTools: fonte falhou -> " + url + " (" + e.getMessage() + ")");
            }
        }
        listener.onLog("SkyTools: todas as fontes falharam: " + tried);
        return null;
    }

    private byte[] downloadBytes(String url) throws IOException {
        Request req = new Request.Builder()
                .url(url)
                .header("User-Agent", "SkyToolsPlugin/1.7")
                .header("Accept", "application/zip, application/octet-stream, */*")
                .build();
        try (Response resp = http.newCall(req).execute()) {
            if (!resp.isSuccessful()) throw new IOException("HTTP " + resp.code());
            ResponseBody body = resp.body();
            if (body == null) return new byte[0];
            return body.bytes();
        }
    }

    private static boolean isZip(byte[] b) {
        return b.length > 4 && b[0] == 0x50 && b[1] == 0x4B && b[2] == 0x03 && b[3] == 0x04;
    }

    private Map<String, byte[]> unpackZip(byte[] zipBytes) throws IOException {
        // Simple single-pass unpack into memory (manifests are small).
        java.util.LinkedHashMap<String, byte[]> out = new java.util.LinkedHashMap<>();
        try (ZipInputStream zis = new ZipInputStream(new BufferedInputStream(
                new java.io.ByteArrayInputStream(zipBytes)))) {
            ZipEntry entry;
            while ((entry = zis.getNextEntry()) != null) {
                if (cancelled) break;
                if (entry.isDirectory()) continue;
                ByteArrayOutputStream baos = new ByteArrayOutputStream();
                copy(zis, baos);
                out.put(entry.getName(), baos.toByteArray());
                zis.closeEntry();
            }
        }
        return out;
    }

    private void downloadDepots(File depotCache, List<String> manifests) throws IOException {
        // For each manifest, parse file entries and fetch each chunk from the Steam CDN.
        int total = manifests.size();
        int done = 0;
        for (String manifestName : manifests) {
            if (cancelled) return;
            File manifestFile = new File(depotCache, manifestName);
            List<DepotFile> files = parseManifest(manifestFile);
            listener.onLog("SkyTools: " + manifestName + " -> " + files.size() + " arquivo(s)");
            int fdone = 0;
            for (DepotFile df : files) {
                if (cancelled) return;
                File dst = new File(outDir, df.relPath);
                dst.getParentFile().mkdirs();
                try {
                    downloadFile(df.cdnUrl, dst);
                } catch (IOException e) {
                    listener.onLog("SkyTools: falhou " + df.relPath + " — " + e.getMessage());
                }
                fdone++;
                int pct = (int) (((double) (done * 1000 + fdone) / (total * 1000)) * 100);
                listener.onPercent(Math.min(100, pct));
            }
            done++;
        }
    }

    private List<DepotFile> parseManifest(File manifestFile) throws IOException {
        List<DepotFile> files = new ArrayList<>();
        // .manifest is a binary KeyValue; do a best-effort text scan for file URLs/paths.
        String text = new String(readBytes(manifestFile), StandardCharsets.UTF_8);
        Pattern rel = Pattern.compile("\"file\"\\s+\"([^\"]+)\"");
        Pattern size = Pattern.compile("\"size\"\\s+\"(\\d+)\"");
        Matcher m = rel.matcher(text);
        int idx = 0;
        while (m.find()) {
            String relPath = m.group(1);
            // Best-effort CDN URL: Steam content server pattern. Without a depot key we fetch
            // the raw (encrypted) chunk; decryption is handled by Steam at install time.
            String cdnUrl = "https://cdn.steampowered.com/" + appId + "/" + relPath;
            files.add(new DepotFile(relPath, cdnUrl));
            idx++;
        }
        return files;
    }

    private void downloadFile(String url, File dst) throws IOException {
        Request req = new Request.Builder().url(url).header("User-Agent", "SkyToolsPlugin/1.7").build();
        try (Response resp = http.newCall(req).execute()) {
            if (!resp.isSuccessful()) throw new IOException("HTTP " + resp.code());
            try (ResponseBody body = resp.body(); InputStream in = body.byteStream();
                 OutputStream out = new FileOutputStream(dst)) {
                if (body != null) copy(in, out);
            }
        }
    }

    private void writeFile(File f, byte[] b) throws IOException {
        f.getParentFile().mkdirs();
        try (FileOutputStream out = new FileOutputStream(f)) {
            out.write(b);
        }
    }

    private static byte[] readBytes(File f) throws IOException {
        try (InputStream in = new BufferedInputStream(new java.io.FileInputStream(f))) {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            copy(in, baos);
            return baos.toByteArray();
        }
    }

    private static void copy(InputStream in, OutputStream out) throws IOException {
        byte[] buf = new byte[8192];
        int n;
        while ((n = in.read(buf)) > 0) out.write(buf, 0, n);
    }

    private static class DepotFile {
        final String relPath;
        final String cdnUrl;
        DepotFile(String relPath, String cdnUrl) { this.relPath = relPath; this.cdnUrl = cdnUrl; }
    }

    @Override
    public void cancel() { cancelled = true; }
}
