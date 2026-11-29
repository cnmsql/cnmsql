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

// When the operator issues no certificates for the Cluster there is no CA
// Issuer to sign the pooler's, so both TLS Secrets must be supplied, whether
// or not the Cluster names its CA Secret.
func TestPoolerWebhookRequiresTLSSecretsWhenOperatorIssuesNone(t *testing.T) {
	const clientField, serverField = "spec.certificates.clientTLSSecret", "spec.certificates.serverTLSSecret"
	for _, caSecret := range []string{"", "ca"} {
		cluster := &mysqlv1alpha1.Cluster{
			ObjectMeta: metav1.ObjectMeta{Name: "shared", Namespace: "default"},
			Spec: mysqlv1alpha1.ClusterSpec{Certificates: &mysqlv1alpha1.CertificatesConfiguration{
				ServerCASecret:       caSecret,
				ServerTLSSecret:      "server",
				ReplicationTLSSecret: "repl",
			}},
		}
		v := newPoolerValidator(cluster)
		cases := []struct {
			name          string
			certs         *mysqlv1alpha1.PoolerCertificates
			want, wantNot []string
		}{
			{"both missing", nil, []string{clientField, serverField}, nil},
			{"only server missing", &mysqlv1alpha1.PoolerCertificates{ClientTLSSecret: "c"}, []string{serverField}, []string{clientField}},
			{"only client missing", &mysqlv1alpha1.PoolerCertificates{ServerTLSSecret: "s"}, []string{clientField}, []string{serverField}},
			{"both set", &mysqlv1alpha1.PoolerCertificates{ClientTLSSecret: "c", ServerTLSSecret: "s"}, nil, nil},
		}
		for _, tc := range cases {
			t.Run(tc.name+"/ca="+caSecret, func(t *testing.T) {
				p := poolerFor("shared")
				p.Spec.Certificates = tc.certs
				resp := v.Handle(t.Context(), poolerReq(t, "", p, nil))
				if len(tc.want) == 0 {
					if !resp.Allowed {
						t.Fatalf("expected allowed, got %s", resp.Result.Message)
					}
					return
				}
				if resp.Allowed {
					t.Fatal("expected denial")
				}
				for _, f := range tc.want {
					if !strings.Contains(resp.Result.Message, f) {
						t.Errorf("message does not name %s: %s", f, resp.Result.Message)
					}
				}
				for _, f := range tc.wantNot {
					if strings.Contains(resp.Result.Message, f) {
						t.Errorf("message names %s unexpectedly: %s", f, resp.Result.Message)
					}
				}
			})
		}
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

// A Cluster with its own client CA verifies client certificates against that
// CA, which the operator's <cluster>-ca Issuer does not sign with, so the
// pooler client certificate must be supplied even though the operator issues
// the Cluster's other certificates.
func TestPoolerWebhookRequiresClientTLSSecretWithClusterClientCA(t *testing.T) {
	cluster := &mysqlv1alpha1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Name: "shared", Namespace: "default"},
		Spec: mysqlv1alpha1.ClusterSpec{Certificates: &mysqlv1alpha1.CertificatesConfiguration{
			ClientCASecret:       "client-ca",
			ReplicationTLSSecret: "repl",
		}},
	}
	if !cluster.OperatorIssuesCertificates() {
		t.Fatal("test setup: the operator should issue certificates for this Cluster")
	}
	v := newPoolerValidator(cluster)

	resp := v.Handle(t.Context(), poolerReq(t, "", poolerFor("shared"), nil))
	if resp.Allowed {
		t.Fatal("expected denial")
	}
	if !strings.Contains(resp.Result.Message, "spec.certificates.clientTLSSecret") ||
		!strings.Contains(resp.Result.Message, "client-ca") {
		t.Fatalf("message does not name the field and the client CA: %s", resp.Result.Message)
	}
	if strings.Contains(resp.Result.Message, "serverTLSSecret") {
		t.Fatalf("serverTLSSecret is not required here: %s", resp.Result.Message)
	}

	p := poolerFor("shared")
	p.Spec.Certificates = &mysqlv1alpha1.PoolerCertificates{ClientTLSSecret: "c"}
	if resp := v.Handle(t.Context(), poolerReq(t, "", p, nil)); !resp.Allowed {
		t.Fatalf("expected allowed, got %s", resp.Result.Message)
	}
}
