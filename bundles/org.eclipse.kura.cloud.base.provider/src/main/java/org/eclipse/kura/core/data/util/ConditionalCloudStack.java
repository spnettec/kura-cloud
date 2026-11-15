/*******************************************************************************
 * Copyright (c) 2026 Contributors to the Eclipse Foundation
 * SPDX-License-Identifier: EPL-2.0
 ******************************************************************************/
package org.eclipse.kura.core.data.util;

import java.nio.charset.StandardCharsets;
import java.util.*;
import org.eclipse.kura.KuraException;
import org.eclipse.kura.configuration.*;
import org.eclipse.kura.configuration.ConfigurationRevisionService.*;
import org.osgi.framework.FrameworkUtil;
import org.osgi.framework.InvalidSyntaxException;

/** Native three-component cloud-stack plans shared by the local cloud factories. */
public final class ConditionalCloudStack {
    private static final String DATA_TARGET="DataService.target", TRANSPORT_TARGET="DataTransportService.target";
    private final ConfigurationRevisionService revisions;
    private final String rootFactory, dataFactory, transportFactory;

    public ConditionalCloudStack(ConfigurationService configuration, String rootFactory, String dataFactory,
            String transportFactory) throws Rejected {
        if (!(configuration instanceof ConfigurationRevisionService service)) { throw new Rejected(Reason.UNSUPPORTED); }
        requirePid(rootFactory); requirePid(dataFactory); requirePid(transportFactory);
        this.revisions=service; this.rootFactory=rootFactory; this.dataFactory=dataFactory; this.transportFactory=transportFactory;
    }

    public Set<String> create(String pid, String name, String description) throws KuraException {
        requirePid(pid);
        String dataPid=this.dataFactory+"-"+UUID.randomUUID(), transportPid=this.transportFactory+"-"+UUID.randomUUID();
        Map<String,Object> rootProperties=new HashMap<>(); rootProperties.put(DATA_TARGET,pidFilter(dataPid));
        if(name!=null&&!name.isEmpty())rootProperties.put(ConfigurationService.KURA_CLOUD_FACTORY_NAME,name);
        if(description!=null&&!description.isEmpty())rootProperties.put(ConfigurationService.KURA_CLOUD_FACTORY_DESC,description);
        List<Creation> creations=List.of(new Creation(this.transportFactory,transportPid,Map.of()),
                new Creation(this.dataFactory,dataPid,Map.of(TRANSPORT_TARGET,pidFilter(transportPid))),
                new Creation(this.rootFactory,pid,rootProperties));
        this.revisions.applyConfigurationPlanIfUnchanged(List.of(),creations,Set.of(),Map.of());
        return Set.of(pid,dataPid,transportPid);
    }

    public Map<String,ReadView> read(String pid) throws KuraException {
        requirePid(pid);
        ReadView root=this.revisions.readRevisionView(pid);
        requireFactory(root,this.rootFactory);
        String dataPid=target(root,DATA_TARGET); ReadView data=this.revisions.readRevisionView(dataPid);
        requireFactory(data,this.dataFactory); String transportPid=target(data,TRANSPORT_TARGET);
        if(new HashSet<>(List.of(pid,dataPid,transportPid)).size()!=3)throw new Rejected(Reason.UNSUPPORTED);
        Map<String,ReadView> views=this.revisions.readRevisionViews(Set.of(pid,dataPid,transportPid));
        if(views==null||!views.keySet().equals(Set.of(pid,dataPid,transportPid))
                ||!sameRevision(root,views.get(pid))||!sameRevision(data,views.get(dataPid)))throw new Rejected(Reason.CONFLICT);
        requireFactory(views.get(pid),this.rootFactory);requireFactory(views.get(dataPid),this.dataFactory);
        requireFactory(views.get(transportPid),this.transportFactory);
        if(!dataPid.equals(target(views.get(pid),DATA_TARGET))
                ||!transportPid.equals(target(views.get(dataPid),TRANSPORT_TARGET)))throw new Rejected(Reason.CONFLICT);
        Map<String,ReadView> result=new LinkedHashMap<>();result.put(pid,views.get(pid));
        result.put(dataPid,views.get(dataPid));result.put(transportPid,views.get(transportPid));
        return Collections.unmodifiableMap(result);
    }

    public void delete(String pid, Map<String,String> expectedRevisions) throws KuraException {
        Map<String,ReadView> current=read(pid);
        if(expectedRevisions==null||!expectedRevisions.keySet().equals(current.keySet()))throw new Rejected(Reason.CONFLICT);
        Map<String,String> expected=new HashMap<>(expectedRevisions), factories=new HashMap<>();
        for(var entry:current.entrySet()){
            String revision=expected.get(entry.getKey());
            if(revision==null||!revision.matches("[0-9a-f]{64}")||!revision.equals(entry.getValue().revision()))throw new Rejected(Reason.CONFLICT);
            factories.put(entry.getKey(),(String)entry.getValue().configuration().getConfigurationProperties().get("service.factoryPid"));
        }
        DeletionGuard guard=new DeletionGuard(factories,Set.of("cloud.endpoint.service.pid","cloud.service.pid"));
        this.revisions.applyConfigurationPlanIfUnchanged(List.of(),List.of(),current.keySet(),expected,guard);
    }

    private static boolean sameRevision(ReadView first, ReadView second){
        return first!=null&&second!=null&&first.revision()!=null&&first.revision().equals(second.revision());
    }
    private static void requireFactory(ReadView view,String factory)throws Rejected {
        if(view==null||view.configuration()==null||view.configuration().getConfigurationProperties()==null
                ||!factory.equals(view.configuration().getConfigurationProperties().get("service.factoryPid")))throw new Rejected(Reason.UNSUPPORTED);
    }
    private static String target(ReadView view,String key)throws Rejected {
        Object value=view.configuration().getConfigurationProperties().get(key);
        String prefix="("+ConfigurationService.KURA_SERVICE_PID+"=";
        if(!(value instanceof String expression)||!expression.startsWith(prefix)||!expression.endsWith(")"))throw new Rejected(Reason.UNSUPPORTED);
        String body=expression.substring(prefix.length(),expression.length()-1);StringBuilder pid=new StringBuilder();
        for(int i=0;i<body.length();i++){
            char character=body.charAt(i);
            if(character=='\\'){
                if(++i>=body.length())throw new Rejected(Reason.UNSUPPORTED);
                pid.append(body.charAt(i));
            }else{
                if(character=='*'||character=='('||character==')')throw new Rejected(Reason.UNSUPPORTED);
                pid.append(character);
            }
        }
        requirePid(pid.toString());
        try{if(!FrameworkUtil.createFilter(expression).matches(Map.of(ConfigurationService.KURA_SERVICE_PID,pid.toString())))throw new Rejected(Reason.UNSUPPORTED);}
        catch(InvalidSyntaxException e){throw new Rejected(Reason.UNSUPPORTED);}
        return pid.toString();
    }
    static String pidFilter(String pid)throws Rejected {
        requirePid(pid);StringBuilder escaped=new StringBuilder();
        for(char character:pid.toCharArray()){
            if(character=='\\'||character=='*'||character=='('||character==')')escaped.append('\\');
            escaped.append(character);
        }
        return "("+ConfigurationService.KURA_SERVICE_PID+"="+escaped+")";
    }
    private static void requirePid(String pid)throws Rejected {
        if(pid==null||pid.isBlank()||pid.getBytes(StandardCharsets.UTF_8).length>512
                ||pid.codePoints().anyMatch(Character::isISOControl))throw new Rejected(Reason.INVALID_ARGUMENT);
    }
}
