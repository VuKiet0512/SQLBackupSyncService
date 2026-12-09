using System.ServiceProcess;

namespace SQLBackupSyncService
{
    static class Program
    {
        static void Main()
        {
            ServiceBase.Run(new BackupSyncService());
        }
    }
}