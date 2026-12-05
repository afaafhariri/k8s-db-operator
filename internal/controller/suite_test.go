package controller

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	dbv1alpha1 "github.com/afaafhariri/k8s-db-operator/api/v1alpha1"
)

var (
	testCfg         *rest.Config
	k8sClient       client.Client
	testScheme      *runtime.Scheme
	testEnv         *envtest.Environment
	mdbReconciler   *ManagedDatabaseReconciler
	smReconciler    *SchemaMigrationReconciler
	testManagerDone chan struct{}
)

const (
	testTimeout  = 15 * time.Second
	testInterval = 100 * time.Millisecond
)

func TestMain(m *testing.M) {
	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))

	testScheme = runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(testScheme); err != nil {
		fmt.Fprintf(os.Stderr, "add client-go scheme: %v\n", err)
		os.Exit(1)
	}
	if err := dbv1alpha1.AddToScheme(testScheme); err != nil {
		fmt.Fprintf(os.Stderr, "add dbv1alpha1 scheme: %v\n", err)
		os.Exit(1)
	}

	testEnv = &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}

	var err error
	testCfg, err = testEnv.Start()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start envtest: %v\n", err)
		os.Exit(1)
	}

	k8sClient, err = client.New(testCfg, client.Options{Scheme: testScheme})
	if err != nil {
		fmt.Fprintf(os.Stderr, "create direct k8s client: %v\n", err)
		_ = testEnv.Stop()
		os.Exit(1)
	}

	mgr, err := ctrl.NewManager(testCfg, ctrl.Options{
		Scheme:  testScheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "create manager: %v\n", err)
		_ = testEnv.Stop()
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())

	if err := IndexSchemaMigrationByDatabaseRef(ctx, mgr); err != nil {
		fmt.Fprintf(os.Stderr, "register field indexer: %v\n", err)
		cancel()
		_ = testEnv.Stop()
		os.Exit(1)
	}

	mdbReconciler = &ManagedDatabaseReconciler{
		Client:   mgr.GetClient(),
		Scheme:   mgr.GetScheme(),
		Recorder: mgr.GetEventRecorder("manageddatabase-controller"),
	}
	if err := mdbReconciler.SetupWithManager(mgr); err != nil {
		fmt.Fprintf(os.Stderr, "setup ManagedDatabaseReconciler: %v\n", err)
		cancel()
		_ = testEnv.Stop()
		os.Exit(1)
	}

	smReconciler = &SchemaMigrationReconciler{
		Client:        mgr.GetClient(),
		Scheme:        mgr.GetScheme(),
		Recorder:      mgr.GetEventRecorder("schemamigration-controller"),
		MigratorImage: "db-operator:test",
	}
	if err := smReconciler.SetupWithManager(mgr); err != nil {
		fmt.Fprintf(os.Stderr, "setup SchemaMigrationReconciler: %v\n", err)
		cancel()
		_ = testEnv.Stop()
		os.Exit(1)
	}

	testManagerDone = make(chan struct{})
	go func() {
		defer close(testManagerDone)
		if startErr := mgr.Start(ctx); startErr != nil {
			fmt.Fprintf(os.Stderr, "manager exited with error: %v\n", startErr)
		}
	}()

	if !mgr.GetCache().WaitForCacheSync(ctx) {
		fmt.Fprintln(os.Stderr, "failed waiting for manager cache sync")
		cancel()
		<-testManagerDone
		_ = testEnv.Stop()
		os.Exit(1)
	}

	code := m.Run()

	cancel()
	<-testManagerDone
	if err := testEnv.Stop(); err != nil {
		fmt.Fprintf(os.Stderr, "stop envtest: %v\n", err)
		os.Exit(1)
	}
	os.Exit(code)
}

func createTestNamespace(t *testing.T, prefix string) string {
	t.Helper()
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: prefix + "-",
		},
	}
	if err := k8sClient.Create(context.Background(), ns); err != nil {
		t.Fatalf("create namespace: %v", err)
	}
	return ns.Name
}
