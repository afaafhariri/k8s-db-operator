package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	dbv1alpha1 "github.com/afaafhariri/k8s-db-operator/api/v1alpha1"
	"github.com/afaafhariri/k8s-db-operator/cmd/migrator"
	"github.com/afaafhariri/k8s-db-operator/internal/controller"
	_ "github.com/afaafhariri/k8s-db-operator/internal/metrics"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(dbv1alpha1.AddToScheme(scheme))
}

func main() {
	var (
		mode                 string
		metricsAddr          string
		probeAddr            string
		pprofAddr            string
		enableLeaderElection bool
		leaderElectionID     string
		migratorImage        string

		dsn              string
		version          string
		sqlFile          string
		checksum         string
		lockTimeout      string
		statementTimeout string
	)

	flag.StringVar(&mode, "mode", "manager", "Execution mode: manager or migrate.")
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "Address for the Prometheus metrics endpoint.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "Address for healthz/readyz endpoints.")
	flag.StringVar(&pprofAddr, "pprof-bind-address", "", "Optional address for pprof endpoints (e.g. :6060).")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false, "Enable leader election for controller manager.")
	flag.StringVar(&leaderElectionID, "leader-election-id", "db-operator.platform.io", "Leader election lease name.")
	flag.StringVar(&migratorImage, "migrator-image", "db-operator:dev", "Container image used for SchemaMigration Jobs.")

	flag.StringVar(&dsn, "dsn", "", "PostgreSQL DSN (defaults to MIGRATION_DSN env var).")
	flag.StringVar(&version, "version", "", "Schema migration version.")
	flag.StringVar(&sqlFile, "sql-file", "", "Path to SQL file to apply in migrate mode.")
	flag.StringVar(&checksum, "checksum", "", "Expected SHA-256 checksum of normalized SQL.")
	flag.StringVar(&lockTimeout, "lock-timeout", "5s", "PostgreSQL lock_timeout.")
	flag.StringVar(&statementTimeout, "statement-timeout", "60s", "PostgreSQL statement_timeout.")

	zapOpts := zap.Options{Development: false}
	zapOpts.BindFlags(flag.CommandLine)
	flag.Parse()

	if mode == "migrate" {
		if dsn == "" {
			dsn = os.Getenv("MIGRATION_DSN")
		}
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()

		err := migrator.Run(ctx, migrator.Config{
			DSN:                dsn,
			Version:            version,
			SQLFile:            sqlFile,
			Checksum:           checksum,
			LockTimeout:        lockTimeout,
			StatementTimeout:   statementTimeout,
			TerminationLogPath: "/dev/termination-log",
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "migration failed: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("migration %s applied successfully\n", version)
		return
	}

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zapOpts)))

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress: probeAddr,
		PprofBindAddress:       pprofAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       leaderElectionID,
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	ctx := ctrl.SetupSignalHandler()

	if err := controller.IndexSchemaMigrationByDatabaseRef(ctx, mgr); err != nil {
		setupLog.Error(err, "unable to register SchemaMigration databaseRef index")
		os.Exit(1)
	}

	if err := (&controller.ManagedDatabaseReconciler{
		Client:   mgr.GetClient(),
		Scheme:   mgr.GetScheme(),
		Recorder: mgr.GetEventRecorder("manageddatabase-controller"),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "ManagedDatabase")
		os.Exit(1)
	}

	if err := (&controller.SchemaMigrationReconciler{
		Client:        mgr.GetClient(),
		Scheme:        mgr.GetScheme(),
		Recorder:      mgr.GetEventRecorder("schemamigration-controller"),
		MigratorImage: migratorImage,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "SchemaMigration")
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("starting manager", "leaderElection", enableLeaderElection, "leaderElectionID", leaderElectionID)
	if err := mgr.Start(ctx); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}
