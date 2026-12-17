// © 2025 Sharon Aicler (saichler@gmail.com)
//
// Layer 8 Ecosystem is licensed under the Apache License, Version 2.0.
// You may obtain a copy of the License at:
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package manager

import (
	"github.com/saichler/l8reflect/go/reflect/helping"
	"github.com/saichler/l8srlz/go/serialize/object"
	"github.com/saichler/l8types/go/ifs"
)

// stripSecrets blanks the secret fields of a GET response to a user. Internal
// requests get the response as is.
func (this *ServiceManager) stripSecrets(resp ifs.IElements, action ifs.Action, msg *ifs.Message, vnic ifs.IVNic) ifs.IElements {
	if resp == nil || (action != ifs.GET && action != ifs.MapR_GET) || !isUserAaaId(msg.AAAId()) {
		return resp
	}
	keys, errs := resp.Keys(), resp.Errors()
	result := object.NewQueryResult([]interface{}{}, resp.Metadata()).(*object.Elements)
	stripped := false
	for i, elem := range resp.Elements() {
		clean, changed := helping.CloneWithoutSecrets(vnic.Resources().Introspector(), elem)
		result.Add(clean, keys[i], errs[i])
		stripped = stripped || changed
	}
	if !stripped {
		return resp
	}
	return result
}

// isUserAaaId is the rule ScopeView uses: an empty aaaId is 36 zero bytes,
// not "", once the message has been sent over the network.
func isUserAaaId(aaaId string) bool {
	return len(aaaId) >= 36 && aaaId[35] != 0
}
