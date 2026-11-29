package v1alpha1

import (
	"encoding/json"
	"strings"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
)

func poolerFor(cluster string) *mysqlv1alpha1.Pooler {
	return &mysqlv1alpha1.Pooler{
		ObjectMeta: metav1.ObjectMeta{Name: "pool", Namespace: "default"},
		Spec: mysqlv1alpha1.PoolerSpec{
			Cluster: mysqlv1alpha1.LocalObjectReference{Name: cluster},
		},
	}
}

func poolerReq(t *testing.T, op admissionv1.Operation, obj, old *mysqlv1alpha1.Pooler) admission.Request {
	t.Helper()
	raw := func(p *mysqlv1alpha1.Pooler) runtime.RawExtension {
		b, err := json.Marshal(p)
		if err != nil {
			t.Fatalf("marshal Pooler: %v", err)
		}
		return runtime.RawExtension{Raw: b}
	}
	req := admission.Request{}
	req.Name = "pool"
	req.Namespace = "default"
	req.Operation = admissionv1.Create
	if op != "" {
		req.Operation = op
	}
	req.Object = raw(obj)
	if old != nil {
		req.OldObject = raw(old)
	}
	return req
}

func newPoolerValidator(objs ...client.Object) *PoolerValidator {
	scheme := schemeForTests()
	return &PoolerValidator{
		Decoder: admission.NewDecoder(scheme),
		Client:  fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build(),
	}
}

func TestPoolerWebhookRejectsInvalidSpec(t *testing.T) {
	p := poolerFor("shared")
	p.Spec.ProxySQL = &mysqlv1alpha1.ProxySQLConfiguration{Parameters: map[string]string{"admin-credentials": "x"}}
	resp := newPoolerValidator().Handle(t.Context(), poolerReq(t, "", p, nil))
	if resp.Allowed {
		t.Fatal("expected denial")
	}
	if !strings.Contains(resp.Result.Message, "admin-* variables cannot be set") {
		t.Fatalf("unexpected message: %s", resp.Result.Message)
	}
}

func TestPoolerWebhookRequiresClientTLSSecretForUserCA(t *testing.T) {
	cluster := &mysqlv1alpha1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Name: "shared", Namespace: "default"},
		Spec: mysqlv1alpha1.ClusterSpec{Certificates: &mysqlv1alpha1.CertificatesConfiguration{
			ServerCASecret:       "ca",
			ServerTLSSecret:      "server",
			ReplicationTLSSecret: "repl",
		}},
	}
	v := newPoolerValidator(cluster)

	resp := v.Handle(t.Context(), poolerReq(t, "", poolerFor("shared"), nil))
	if resp.Allowed {
		t.Fatal("expected denial without clientTLSSecret")
	}
	if !strings.Contains(resp.Result.Message, "spec.certificates.clientTLSSecret") {
		t.Fatalf("message does not name the field: %s", resp.Result.Message)
	}

	p := poolerFor("shared")
	p.Spec.Certificates = &mysqlv1alpha1.PoolerCertificates{ClientTLSSecret: "pooler-client"}
	resp = v.Handle(t.Context(), poolerReq(t, "", p, nil))
	if !resp.Allowed {
		t.Fatalf("expected allowed, got %s", resp.Result.Message)
	}
}

func TestPoolerWebhookAllowsOperatorIssuedCA(t *testing.T) {
	cluster := &mysqlv1alpha1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Name: "shared", Namespace: "default"},
		Spec: mysqlv1alpha1.ClusterSpec{Certificates: &mysqlv1alpha1.CertificatesConfiguration{
			ServerCASecret: "ca",
		}},
	}
	resp := newPoolerValidator(cluster).Handle(t.Context(), poolerReq(t, "", poolerFor("shared"), nil))
	if !resp.Allowed {
		t.Fatalf("expected allowed, got %s", resp.Result.Message)
	}
}

func TestPoolerWebhookAllowsMissingCluster(t *testing.T) {
	resp := newPoolerValidator().Handle(t.Context(), poolerReq(t, "", poolerFor("absent"), nil))
	if !resp.Allowed {
		t.Fatalf("expected allowed, got %s", resp.Result.Message)
	}
}

func TestPoolerWebhookRejectsClusterChange(t *testing.T) {
	resp := newPoolerValidator().Handle(t.Context(),
		poolerReq(t, admissionv1.Update, poolerFor("b"), poolerFor("a")))
	if resp.Allowed {
		t.Fatal("expected denial")
	}
	if !strings.Contains(resp.Result.Message, "immutable") {
		t.Fatalf("unexpected message: %s", resp.Result.Message)
	}
}
