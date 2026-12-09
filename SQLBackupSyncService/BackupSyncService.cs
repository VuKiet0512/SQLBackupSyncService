using System;
using System.Collections.Concurrent;
using System.Configuration;
using System.IO;
using System.Linq;
using System.ServiceProcess;
using System.Threading;

namespace SQLBackupSyncService
{
    public sealed class BackupSyncService : ServiceBase
    {
        private sealed class FileJob
        {
            public string Path;
            public long LastSize = -1;
            public DateTime LastWriteUtc = DateTime.MinValue;
            public DateTime StableSince = DateTime.MinValue;
            public DateTime LastWaitLog = DateTime.MinValue;
            public DateTime NextAttemptUtc = DateTime.MinValue;
            public int Attempts;
            public volatile bool Copying;
        }

        private const int BufferSize = 1024 * 1024;

        private readonly ConcurrentDictionary<string, FileJob> _jobs =
            new ConcurrentDictionary<string, FileJob>(StringComparer.OrdinalIgnoreCase);
        private readonly ConcurrentDictionary<string, string> _done =
            new ConcurrentDictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        private FileSystemWatcher _watcher;
        private Thread _scheduler;
        private ManualResetEvent _stopEvent;
        private volatile bool _stopping;
        private volatile bool _rescanRequested;
        private int _activeCopies;

        private string _sourceRoot;
        private string _destinationRoot;
        private string[] _extensions;       // rỗng = tất cả file
        private int _retryCount;
        private int _retryDelaySeconds;
        private int _stableSeconds;
        private int _checkIntervalSeconds;
        private int _maxParallel;
        private int _rescanMinutes;
        private readonly object _logLock = new object();

        public BackupSyncService()
        {
            ServiceName = "SQLBackupSyncService";
            CanStop = true;
            AutoLog = false;
        }

        // ------------------------------------------------------------
        // Start / Stop
        // ------------------------------------------------------------
        protected override void OnStart(string[] args)
        {
            _sourceRoot = NormalizeRoot(ConfigurationManager.AppSettings["SourceFolder"]);
            _destinationRoot = NormalizeRoot(ConfigurationManager.AppSettings["DestinationFolder"]);
            _retryCount = ReadInt("RetryCount", 10);
            _retryDelaySeconds = ReadInt("RetryDelaySeconds", 5);
            _stableSeconds = ReadInt("FileStableSeconds", 30);
            _checkIntervalSeconds = ReadInt("FileCheckIntervalSeconds", 5);
            _maxParallel = ReadInt("MaxParallelCopies", 2);
            _rescanMinutes = ReadInt("RescanIntervalMinutes", 5);

            string ext = ConfigurationManager.AppSettings["Extensions"];
            _extensions = String.IsNullOrWhiteSpace(ext) || ext.Trim() == "*"
                ? new string[0]
                : ext.Split(new[] { ';', ',' }, StringSplitOptions.RemoveEmptyEntries)
                     .Select(x => x.Trim().StartsWith(".") ? x.Trim() : "." + x.Trim())
                     .ToArray();

            if (!Directory.Exists(_sourceRoot))
                throw new DirectoryNotFoundException("Không tìm thấy thư mục nguồn: " + _sourceRoot);

            if (String.Equals(_sourceRoot, _destinationRoot, StringComparison.OrdinalIgnoreCase) ||
                (_destinationRoot + Path.DirectorySeparatorChar).StartsWith(
                    _sourceRoot + Path.DirectorySeparatorChar, StringComparison.OrdinalIgnoreCase))
                throw new ConfigurationErrorsException("Thư mục đích không được nằm trong thư mục nguồn.");

            _stopping = false;
            _rescanRequested = true;   // quét ngay khi khởi động
            _activeCopies = 0;
            _jobs.Clear();
            _done.Clear();
            _stopEvent = new ManualResetEvent(false);

            _watcher = new FileSystemWatcher(_sourceRoot)
            {
                IncludeSubdirectories = true,
                NotifyFilter = NotifyFilters.FileName | NotifyFilters.LastWrite |
                               NotifyFilters.Size | NotifyFilters.CreationTime,
                InternalBufferSize = 64 * 1024
            };
            _watcher.Created += (s, e) => Enqueue(e.FullPath);
            _watcher.Changed += (s, e) => Enqueue(e.FullPath);
            _watcher.Renamed += (s, e) => Enqueue(e.FullPath);
            _watcher.Error += (s, e) =>
            {
                Log("FileSystemWatcher error: " + e.GetException().Message);
                _rescanRequested = true;
            };
            _watcher.EnableRaisingEvents = true;

            _scheduler = new Thread(SchedulerLoop) { IsBackground = true, Name = "SQLBackupSyncScheduler" };
            _scheduler.Start();

            Log("Service started. Source=" + _sourceRoot + "; Destination=" + _destinationRoot +
                "; MaxParallelCopies=" + _maxParallel);
        }

        protected override void OnStop()
        {
            _stopping = true;
            if (_stopEvent != null) _stopEvent.Set();

            if (_watcher != null)
            {
                _watcher.EnableRaisingEvents = false;
                _watcher.Dispose();
                _watcher = null;
            }

            if (_scheduler != null) _scheduler.Join(TimeSpan.FromSeconds(15));

            DateTime deadline = DateTime.UtcNow.AddSeconds(15);
            while (Thread.VolatileRead(ref _activeCopies) > 0 && DateTime.UtcNow < deadline)
                Thread.Sleep(200);

            Log("Service stopped.");
        }

        // ------------------------------------------------------------
        // Phát hiện file
        // ------------------------------------------------------------
        private bool IsWanted(string path)
        {
            if (String.IsNullOrEmpty(path)) return false;
            string ext = Path.GetExtension(path);
            if (String.Equals(ext, ".syncing", StringComparison.OrdinalIgnoreCase)) return false;
            if (_extensions.Length == 0) return true;
            return _extensions.Any(x => String.Equals(x, ext, StringComparison.OrdinalIgnoreCase));
        }

        // Mỗi đường dẫn chỉ có 1 job: event trùng bị bỏ qua.
        private void Enqueue(string path)
        {
            if (_stopping || !IsWanted(path)) return;
            try
            {
                if (Directory.Exists(path)) return;
                _jobs.TryAdd(path, new FileJob { Path = path });
            }
            catch (Exception ex) { Log("Enqueue error: " + ex.Message); }
        }

        private void ScanSource()
        {
            try
            {
                foreach (string file in Directory.EnumerateFiles(_sourceRoot, "*", SearchOption.AllDirectories))
                {
                    if (_stopping) break;
                    if (!IsWanted(file) || _jobs.ContainsKey(file)) continue;

                    try
                    {
                        var fi = new FileInfo(file);
                        string sig;
                        if (_done.TryGetValue(file, out sig) && sig == Signature(fi.Length, fi.LastWriteTimeUtc))
                            continue;
                    }
                    catch (IOException) { }

                    Enqueue(file);
                }
            }
            catch (Exception ex) { Log("Scan error: " + ex.Message); }
        }

        // ------------------------------------------------------------
        // Scheduler: kiểm tra mọi file đang chờ, không chặn nhau
        // ------------------------------------------------------------
        private void SchedulerLoop()
        {
            DateTime nextRescan = DateTime.UtcNow;

            while (!_stopping)
            {
                try
                {
                    if (_rescanRequested || DateTime.UtcNow >= nextRescan)
                    {
                        _rescanRequested = false;
                        ScanSource();
                        nextRescan = DateTime.UtcNow.AddMinutes(_rescanMinutes);
                    }

                    DateTime now = DateTime.UtcNow;
                    foreach (FileJob job in _jobs.Values.ToList())
                    {
                        if (_stopping) break;
                        if (job.Copying || now < job.NextAttemptUtc) continue;

                        try { Evaluate(job, now); }
                        catch (Exception ex)
                        {
                            Log("Evaluate error: " + job.Path + " - " + ex.Message);
                            job.NextAttemptUtc = DateTime.UtcNow.AddSeconds(_checkIntervalSeconds);
                        }
                    }
                }
                catch (Exception ex) { Log("Scheduler error: " + ex); }

                _stopEvent.WaitOne(_checkIntervalSeconds * 1000);
            }
        }

        private void Evaluate(FileJob job, DateTime now)
        {
            var info = new FileInfo(job.Path);
            if (!info.Exists) { Drop(job); return; }

            long size = info.Length;
            DateTime write = info.LastWriteTimeUtc;

            // Còn thay đổi => SQL Server vẫn đang ghi
            if (size <= 0 || size != job.LastSize || write != job.LastWriteUtc)
            {
                job.LastSize = size;
                job.LastWriteUtc = write;
                job.StableSince = DateTime.MinValue;
                LogWaiting(job, now);
                return;
            }

            if (job.StableSince == DateTime.MinValue) job.StableSince = now;
            if ((now - job.StableSince).TotalSeconds < _stableSeconds)
            {
                LogWaiting(job, now);
                return;
            }

            string sig = Signature(size, write);
            string doneSig;
            if (_done.TryGetValue(job.Path, out doneSig) && doneSig == sig) { Drop(job); return; }

            if (IsAlreadySynced(job.Path, size, write))
            {
                _done[job.Path] = sig;
                Log("Skipped (đích đã giống nguồn): " + job.Path);
                Drop(job);
                return;
            }

            // SQL Server còn giữ file thì không mở độc quyền được
            try { using (new FileStream(job.Path, FileMode.Open, FileAccess.Read, FileShare.None)) { } }
            catch (IOException) { LogWaiting(job, now); return; }
            catch (UnauthorizedAccessException ex)
            {
                Log("Access denied: " + job.Path + " - " + ex.Message);
                job.NextAttemptUtc = DateTime.UtcNow.AddSeconds(_checkIntervalSeconds);
                return;
            }

            // Hết slot song song: để lượt sau (file vẫn giữ trạng thái ổn định)
            if (Thread.VolatileRead(ref _activeCopies) >= _maxParallel) return;

            job.Copying = true;
            Interlocked.Increment(ref _activeCopies);
            Log("File backup completed: " + job.Path);

            ThreadPool.QueueUserWorkItem(delegate
            {
                try { CopyJob(job); }
                catch (Exception ex) { Log("CopyJob fatal: " + job.Path + " - " + ex); job.Copying = false; }
                finally { Interlocked.Decrement(ref _activeCopies); }
            });
        }

        private void Drop(FileJob job)
        {
            FileJob tmp;
            _jobs.TryRemove(job.Path, out tmp);
        }

        private void LogWaiting(FileJob job, DateTime now)
        {
            if ((now - job.LastWaitLog).TotalSeconds >= 60)
            {
                Log("Waiting for backup file to complete: " + job.Path);
                job.LastWaitLog = now;
            }
        }

        // ------------------------------------------------------------
        // Copy
        // ------------------------------------------------------------
        private void CopyJob(FileJob job)
        {
            string source = job.Path;
            string temp = null;

            try
            {
                string destination = Path.Combine(_destinationRoot, GetRelativePath(_sourceRoot, source));
                Directory.CreateDirectory(Path.GetDirectoryName(destination));
                temp = destination + ".syncing";

                long length;
                DateTime writeUtc;

                using (var input = new FileStream(source, FileMode.Open, FileAccess.Read,
                           FileShare.Read, BufferSize, FileOptions.SequentialScan))
                {
                    length = input.Length;
                    writeUtc = File.GetLastWriteTimeUtc(source);

                    using (var output = new FileStream(temp, FileMode.Create, FileAccess.Write,
                               FileShare.None, BufferSize))
                    {
                        var buffer = new byte[BufferSize];
                        int read;
                        while ((read = input.Read(buffer, 0, buffer.Length)) > 0)
                        {
                            if (_stopping) throw new OperationCanceledException();
                            output.Write(buffer, 0, read);
                        }
                    }
                }

                var after = new FileInfo(source);
                if (!after.Exists || after.Length != length || after.LastWriteTimeUtc != writeUtc)
                    throw new IOException("File nguồn thay đổi trong lúc copy.");
                if (new FileInfo(temp).Length != length)
                    throw new IOException("File tạm không đủ dung lượng.");

                File.SetLastWriteTimeUtc(temp, writeUtc);

                if (File.Exists(destination))
                {
                    try { File.Replace(temp, destination, null); }
                    catch { File.Delete(destination); File.Move(temp, destination); }
                }
                else File.Move(temp, destination);

                _done[source] = Signature(length, writeUtc);
                Log("Copied: " + source + " -> " + destination + " (" + length + " bytes)");

                job.Copying = false;
                Drop(job);

                // Nếu nguồn đã đổi sau khi copy thì đưa vào xử lý lại
                var now = new FileInfo(source);
                if (now.Exists && Signature(now.Length, now.LastWriteTimeUtc) != _done[source])
                    Enqueue(source);
            }
            catch (OperationCanceledException)
            {
                TryDelete(temp);
                job.Copying = false;
            }
            catch (Exception ex)
            {
                TryDelete(temp);
                job.Attempts++;
                Log("Attempt " + job.Attempts + "/" + _retryCount + " failed for " + source + ": " + ex.Message);

                job.LastSize = -1;
                job.StableSince = DateTime.MinValue;

                if (job.Attempts >= _retryCount)
                {
                    Log("Tạm bỏ, sẽ thử lại ở lần quét kế tiếp: " + source);
                    job.Copying = false;
                    Drop(job);
                }
                else
                {
                    job.NextAttemptUtc = DateTime.UtcNow.AddSeconds(_retryDelaySeconds);
                    job.Copying = false;
                }
            }
        }

        private bool IsAlreadySynced(string source, long size, DateTime writeUtc)
        {
            try
            {
                var d = new FileInfo(Path.Combine(_destinationRoot, GetRelativePath(_sourceRoot, source)));
                return d.Exists && d.Length == size &&
                       Math.Abs((d.LastWriteTimeUtc - writeUtc).TotalSeconds) <= 2;
            }
            catch { return false; }
        }

        // ------------------------------------------------------------
        // Helpers
        // ------------------------------------------------------------
        private static string Signature(long length, DateTime writeUtc)
        {
            return length + "|" + writeUtc.Ticks;
        }

        private static string GetRelativePath(string root, string fullPath)
        {
            string prefix = root.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar)
                            + Path.DirectorySeparatorChar;
            if (!fullPath.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
                throw new InvalidOperationException("File nằm ngoài thư mục nguồn: " + fullPath);
            return fullPath.Substring(prefix.Length);
        }

        private static string NormalizeRoot(string value)
        {
            if (String.IsNullOrWhiteSpace(value))
                throw new ConfigurationErrorsException("Thiếu cấu hình thư mục.");
            return Path.GetFullPath(value.Trim())
                       .TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
        }

        private static int ReadInt(string key, int defaultValue)
        {
            int v;
            return Int32.TryParse(ConfigurationManager.AppSettings[key], out v) && v > 0 ? v : defaultValue;
        }

        private static void TryDelete(string path)
        {
            try { if (!String.IsNullOrEmpty(path) && File.Exists(path)) File.Delete(path); } catch { }
        }

        private void Log(string message)
        {
            try
            {
                string folder = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "Logs");
                Directory.CreateDirectory(folder);
                string file = Path.Combine(folder, "SQLBackupSync.log");
                string line = DateTime.Now.ToString("yyyy-MM-dd HH:mm:ss.fff") + " " + message;

                lock (_logLock)
                {
                    File.AppendAllText(file, line + Environment.NewLine);
                    if (new FileInfo(file).Length > 256 * 1024)
                    {
                        string[] lines = File.ReadAllLines(file);
                        if (lines.Length > 1000)
                            File.WriteAllLines(file, lines.Skip(lines.Length - 1000).ToArray());
                    }
                }
            }
            catch { }
        }
    }
}